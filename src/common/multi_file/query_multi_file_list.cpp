#include "duckdb/common/multi_file/query_multi_file_list.hpp"

#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/multi_file/table_function_multi_file_list.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/prepared_statement.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/main/valid_checker.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

namespace duckdb {

constexpr const char *QueryMultiFileList::FILE_LIST_OPTION;

//! A file list query can read files listed by queries of their own - bound the nesting before it exhausts the stack
static constexpr idx_t MAX_FILE_LIST_QUERY_DEPTH = 8;

QueryMultiFileList::QueryMultiFileList(ClientContext &context_p, string query_p)
    : LazyMultiFileList(&context_p.GetContext()), context(context_p), query(std::move(query_p)) {
}

QueryMultiFileList::~QueryMultiFileList() {
}

//! Leaves the transaction of the caller that the query joined - without a vote to roll it back, the query only reads
static void LeaveFileListTransaction(ClientContext &inner) {
	inner.Destroy();
	if (!inner.transaction.HasActiveTransaction()) {
		return;
	}
	if (ValidChecker::IsInvalidated(inner.transaction.ActiveTransaction())) {
		inner.transaction.Rollback(nullptr);
	} else {
		inner.transaction.Commit();
	}
}

void QueryMultiFileList::ReadQuery() const {
	if (context.internal_depth + 1 > MAX_FILE_LIST_QUERY_DEPTH) {
		throw InvalidInputException("File list queries are nested too deeply (maximum depth %llu) - does the file "
		                            "list query read itself?",
		                            MAX_FILE_LIST_QUERY_DEPTH);
	}
	if (!context.transaction.HasActiveTransaction()) {
		throw InternalException("The file list query is run outside of a transaction");
	}
	// the scan holds the lock of its context: run the query on an internal connection that is interrupted with the
	// caller, and that joins the transaction of the caller so that it sees what the caller sees.
	// The query is read to its end before the connection leaves the transaction: a connection that is still in the
	// transaction when the caller commits would roll it back, and a file list has no point at which the scan is done
	auto connection = Connection::CreateInternal(context);
	auto &inner = *connection.context;
	// resolve names as the caller does (USE, SET schema, SET search_path), unqualified entries included
	auto &caller_paths = ClientData::Get(context).catalog_search_path->GetSetPaths();
	ClientData::Get(inner).catalog_search_path = make_uniq<CatalogSearchPath>(inner, caller_paths);
	ErrorData error;
	try {
		auto statements = connection.ExtractStatements(query);
		if (statements.size() != 1 || statements[0]->type != StatementType::SELECT_STATEMENT) {
			throw InvalidInputException("The file list query must be a single SELECT statement");
		}
		// a failing query affects the transaction of the caller as a failing statement of the caller would
		inner.transaction.InheritTransaction(context);
		auto prepared = connection.Prepare(std::move(statements[0]));
		if (prepared->HasError()) {
			prepared->GetErrorObject().Throw();
		}
		if (!prepared->GetStatementProperties().IsReadOnly()) {
			throw InvalidInputException("The file list query must not modify a database");
		}
		vector<Value> values;
		QueryResultStream<> stream(prepared->Submit(values));
		if (stream.HasError()) {
			stream.GetErrorObject().Throw();
		}
		auto &types = stream.GetTypes();
		if (types.empty() || !TableFunctionMultiFileList::IsFileColumn(types[0])) {
			throw InvalidInputException("The first column of the file list query must hold the files - a VARCHAR path "
			                            "or a file STRUCT - not %s",
			                            types.empty() ? "nothing" : types[0].ToString());
		}
		while (auto chunk = stream.Fetch()) {
			if (chunk->size() == 0) {
				break;
			}
			TableFunctionMultiFileList::AppendFiles(*chunk, Identifier(FILE_LIST_OPTION), "The file list query",
			                                        expanded_files);
		}
		if (stream.HasError()) {
			stream.GetErrorObject().Throw();
		}
	} catch (std::exception &ex) {
		error = ErrorData(ex);
	}
	LeaveFileListTransaction(inner);
	if (error.HasError()) {
		error.Throw("Failed to read the file list query: ");
	}
}

bool QueryMultiFileList::ExpandNextPath() const {
	if (query_read) {
		return false;
	}
	query_read = true;
	auto file_count = expanded_files.size();
	ReadQuery();
	return expanded_files.size() > file_count;
}

} // namespace duckdb
