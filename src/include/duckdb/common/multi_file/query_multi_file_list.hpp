//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/multi_file/query_multi_file_list.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/multi_file/multi_file_list.hpp"

namespace duckdb {
class ClientContext;

//! MultiFileList whose files are the rows of a SQL query - the `file_list` option of the readers. The rows follow
//! the contract of TableFunctionMultiFileList: the first column holds the files (a VARCHAR path, or a file STRUCT or
//! VARIANT with the options to open the file with), an optional second column of type MAP(VARCHAR, ...) further
//! options. The query is a single SELECT that does not modify a database. It runs, when the first file is requested,
//! on an internal connection that joins the transaction of the scan: it sees what the scan sees, is interrupted with
//! it, and resolves names with its search path. Whoever writes the query decides what runs, as for a filter query.
class QueryMultiFileList : public LazyMultiFileList {
public:
	QueryMultiFileList(ClientContext &context, string query);
	~QueryMultiFileList() override;

	//! The reader option that holds the query
	static constexpr const char *FILE_LIST_OPTION = "file_list";

	const string &GetQuery() const {
		return query;
	}

protected:
	bool ExpandNextPath() const override;

private:
	//! Runs the query and appends the files it produces
	void ReadQuery() const;

private:
	ClientContext &context;
	string query;
	mutable bool query_read = false;
};

} // namespace duckdb
