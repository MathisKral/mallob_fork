#include "distributed_clause_storage.hpp"
#include "data/job_transfer.hpp"

template <typename T>
int DistributedClauseStorage::calcVecVecSize(const VecVec<T> &data) {
    int res = 0;
    for (auto it = data.begin(); it != data.end(); ++it) {
        res += it->size();
    }

    return res;
}

void DistributedClauseStorage::printMissingIntervals() {
    std::string missingIntervals;
    for (auto& [begin, end] : _missing_epoch_intervals) 
        missingIntervals += "[" + std::to_string(begin) + "," + std::to_string(end) + ") ";
    if (!missingIntervals.empty())
        LOG(V4_VVER, "DCS missing %s\n", missingIntervals.c_str());
}


std::string DistributedClauseStorage::formatIntervals(std::vector<int> intervals) {

    std::string out("[");

    for (int i = 0; i < intervals.size() - 1; i++) {
        out += "[" + std::to_string(intervals[i]) + "," +
               std::to_string(intervals[i + 1]) + ")";
    }
    out += "]";

    return out;
}

std::string DistributedClauseStorage::formatMerges(VecVec<int> merges) {
    std::string out("[");

    for (auto merge : merges) {
        out += "{";
        for (auto idx : merge) {
            out += std::to_string(idx) + ",";
        }
        out.pop_back();
        out += "}";
    }
    out += "]";

    return out;
}

std::string DistributedClauseStorage::formatMerges2(VecVec<IntPair> merges) {
    std::string out("[");

    for (auto merge : merges) {
        out += "{";
        for (auto idx : merge) {
            out += "(" + std::to_string(idx.first) + "," +
                   std::to_string(idx.second) + "),";
        }
        out.pop_back();
        out += "}";
    }
    out += "]";

    return out;
}

std::string DistributedClauseStorage::formatMerge(std::vector<int> merge) {
    std::string out("{");
    for (int i = 0; i < merge.size() - 1; i++) {
        out += std::to_string(merge[i]) + ",";
    }
    out += std::to_string(merge[merge.size() - 1]) + "}";

    return out;
}

std::string DistributedClauseStorage::formatMerge2(std::vector<IntPair> merge) {
    std::string out("{");
    for (int i = 0; i < merge.size() - 1; i++) {
        out += "[" + std::to_string(merge[i].first) + "," +
               std::to_string(merge[i].second) + "),";
    }
    out += "[" + std::to_string(merge[merge.size() - 1].first) + "," +
           std::to_string(merge[merge.size() - 1].second) + ")}";

    return out;
}

