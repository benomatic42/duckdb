#include "catch.hpp"
#include "duckdb_cpp.hpp"
#include "test_cpp_api.hpp"
#include "test_helpers.hpp"

#include <algorithm>
#include <string>
#include <vector>

// ---------------------------------------------------------------------------
// Stable C++ API: a table function of the C API as the producer of a reader's file list, through the file_list
// option of the readers. The function is an ordinary table function - the planner pushes the filters of the file list
// query into it.
// ---------------------------------------------------------------------------

namespace {

using namespace duckdb::cxx;

std::vector<int64_t> CollectBigints(QueryResult result) {
	std::vector<int64_t> out;
	while (auto chunk = result.FetchChunk()) {
		auto view = chunk.GetVector(0).GetView();
		for (idx_t i = 0; i < chunk.GetRowCount(); i++) {
			REQUIRE(view.IsValid(i));
			out.push_back(view.Data<int64_t>()[view.SelAt(i)]);
		}
	}
	return out;
}

struct FilesBind {
	std::string dir;
	bool operator==(const FilesBind &other) const {
		return dir == other.dir;
	}
};
struct FilesGlobal {
	bool done = false;
};

std::vector<idx_t> files_filter_columns;

// cpp_files(dir): (file VARCHAR, part BIGINT) - the files <dir>_part_1.csv and <dir>_part_2.csv, as a Delta producer
// would list the live files of a table with their partition values
void FilesBind_(TableFunction::BindInput &input) {
	auto &factory = input.GetContext().GetFactory();
	input.AddResultColumn("file", factory.ParseType("VARCHAR"));
	input.AddResultColumn("part", factory.ParseType("BIGINT"));
	input.SetBindData<FilesBind>(FilesBind {std::string(input.GetConstantArgument(0).Get<varchar_t>().view())});
}

void FilesInitGlobal(TableFunction::InitGlobalInput &input) {
	input.SetGlobalState<FilesGlobal>(FilesGlobal {});
}

void FilesExec(TableFunction::ExecInput &input) {
	const auto &bind = input.GetBindData<FilesBind>();
	auto &global = input.GetGlobalState<FilesGlobal>();
	auto chunk = input.GetOutputChunk();
	auto file = chunk.GetVector(0);
	auto part = chunk.GetVector(1);
	if (global.done) {
		file.SetSize(0);
		return;
	}
	auto *parts = part.GetDataMutable<int64_t>();
	for (idx_t i = 0; i < 2; i++) {
		file.AssignString(i, bind.dir + "_part_" + std::to_string(i + 1) + ".csv");
		parts[i] = static_cast<int64_t>(i + 1);
	}
	global.done = true;
	file.SetSize(2);
}

// Records the columns of the filters it is offered, and accepts none: the engine applies them all
void FilesPushdown(TableFunction::FilterPushdownInput &input) {
	for (idx_t i = 0; i < input.GetFilterCount(); i++) {
		auto filter = input.GetFilter(i);
		for (idx_t c = 0; c < filter.GetChildCount(); c++) {
			auto child = filter.GetChild(c);
			if (child.GetType() == ExpressionType::BOUND_COLUMN_REF) {
				files_filter_columns.push_back(input.GetColumnIndex(child.GetColumnIndex()));
			}
		}
	}
}

} // namespace

TEST_CASE("Stable C++API: a table function lists the files of a reader through file_list", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	// the files are named after a prefix: <dir>_part_1.csv and <dir>_part_2.csv
	auto dir = duckdb::TestCreatePath("cpp_file_list");
	conn.Execute("COPY (SELECT range i FROM range(3)) TO '" + dir + "_part_1.csv'").Drain();
	conn.Execute("COPY (SELECT range + 10 i FROM range(2)) TO '" + dir + "_part_2.csv'").Drain();

	auto function = TableFunction::Create(conn.GetFactory());
	function.SetName("cpp_files");
	function.GetSignature().AddParameter("dir", conn.GetFactory().ParseType("VARCHAR"));
	function.SetBindCallback(FilesBind_)
	    .SetInitGlobalCallback(FilesInitGlobal)
	    .SetExecCallback(FilesExec)
	    .SetFilterPushdownCallback(FilesPushdown);
	conn.Register(function);

	// every file the function lists is read
	REQUIRE(CollectBigints(conn.Execute("SELECT count(*) FROM read_csv(file_list := 'SELECT file FROM cpp_files(''" +
	                                    dir + "'')')")) == std::vector<int64_t> {5});

	// a filter of the file list query reaches the function's filter pushdown
	files_filter_columns.clear();
	REQUIRE(CollectBigints(conn.Execute("SELECT count(*) FROM read_csv(file_list := 'SELECT file FROM cpp_files(''" +
	                                    dir + "'') WHERE part = 2')")) == std::vector<int64_t> {2});
	REQUIRE(std::count(files_filter_columns.begin(), files_filter_columns.end(), idx_t(1)) >= 1);

	// with the partition values in the file entry, a filter of the scan prunes the files and reads the value
	REQUIRE(CollectBigints(conn.Execute(
	            "SELECT sum(part) FROM read_csv(file_list := 'SELECT {''filename'': file, ''partition_values'': "
	            "{''part'': part}} FROM cpp_files(''" +
	            dir + "'')') WHERE part = 2")) == std::vector<int64_t> {4});
}
