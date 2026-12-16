#pragma once

#include "app/sat/data/clause.hpp"
#include "app/sat/data/produced_clause_candidate.hpp"
#include "app/sat/job/base_sat_job.hpp"
#include "app/sat/job/job_tree_progress_sharer.hpp"
#include "app/sat/sharing/filter/exact_clause_filter.hpp"
#include "app/sat/sharing/filter/generic_clause_filter.hpp"
#include "app/sat/sharing/store/generic_clause_store.hpp"
#include "app/sat/sharing/store/static_clause_store.hpp"
#include "comm/mympi.hpp"
#include "data/job_transfer.hpp"
#include "util/logger.hpp"
#include "util/option.hpp"
#include "util/params.hpp"
#include "util/sys/background_worker.hpp"
#include "util/sys/threading.hpp"
#include <iterator>
#include <limits>
#include <list>
#include <memory>
#include <mpi.h>
#include <numeric>
#include <string>
#include <utility>
#include <vector>

template<typename T> using VecVec = std::vector<std::vector<T>>;

class DistributedClauseStorage {

private:

    // background task for handling async tasks (e.g., insert and merge)
    struct BackgroundTask {
        enum Type {INSERT, MERGE, REQUEST} type;

        // for INSERT and REQUEST
        std::vector<IntPair> intervals;
        VecVec<int> clauses; // this maybe changes later

        // for MERGE
        const int index {-1};

        bool finished {false};

        BackgroundTask(Type type, std::vector<IntPair>&& intervals, VecVec<int>&& clauses) : 
            type(type), intervals(intervals), clauses(clauses) {}

        BackgroundTask(Type type, const int index) : 
            type(type), index(index) {}
    };

    // subclass worker for performing all data and request processing in the background
    class Worker {

    private:
        // slot structure containing the clauses for one epoch interval
        // [i, j)
        struct Slot {
            int epochBegin;
            int epochEnd;

            // clause database
            StaticClauseStore<true> cdb; // TODO: check if this can be "false"

            Slot(const int epochBegin, const int epochEnd, const Parameters& params, const int totalCapacity) : 
                epochBegin(epochBegin), epochEnd(epochEnd), cdb(
                    params,
                    false,
                    256, 
                    true,
                    totalCapacity
                ) {}
        };

        // max same size slots
        const int _log_slot_base;

        // clause store
        const Parameters& _params;
        const int _total_slot_capacity;
        std::list<Slot> _storage_list;
        std::unique_ptr<GenericClauseStore> _filter_store; // dummy store for the clause filter
        std::unique_ptr<ExactClauseFilter> _filter; // clause insertion filter

        // background worker
        ConditionVariable _cond_var_bg_task;
        Mutex _mtx_bg_task;
        std::list<BackgroundTask> _bg_tasks;
        BackgroundWorker _bg_worker;
        int _num_open_tasks {0};

    public:
        Worker(const int log_slot_base, const Parameters& params, const int totalSlotCapacity) : _log_slot_base(log_slot_base), _params(params),
        _total_slot_capacity(totalSlotCapacity),
        _filter_store(new StaticClauseStore<true>(params, false, 256, true, _total_slot_capacity)),
        _filter(new ExactClauseFilter(*_filter_store, std::numeric_limits<int>::max(), params.strictClauseLengthLimit())) {
            _bg_worker.run([this]() {runBackgroundWorker();});
        }

        void addTask(BackgroundTask::Type type, std::vector<IntPair>&& intervals, VecVec<int>&& clauses) {
            // make sure the background worker is not runnings
            {
                auto lock = _mtx_bg_task.getLock();
                _bg_tasks.emplace_back(type, std::move(intervals), std::move(clauses));
            }
            _cond_var_bg_task.notify();
            _num_open_tasks++;
        }

        void addTask(BackgroundTask::Type type, const int index) {
            // make sure the background worker is not running
            {
                auto lock = _mtx_bg_task.getLock();
                _bg_tasks.emplace_back(type, index);
            }
            _cond_var_bg_task.notify();
            _num_open_tasks++;
        }

        bool hasFinishedTask() {
            if (_num_open_tasks == 0) return false;
            auto lock = _mtx_bg_task.getLock();
            if (_bg_tasks.empty()) return false;
            return _bg_tasks.front().finished;
        }

        BackgroundTask getFinishedTask() {
            auto lock = _mtx_bg_task.getLock();
            BackgroundTask task = std::move(_bg_tasks.front());
            _bg_tasks.pop_front();
            lock.unlock();
            _cond_var_bg_task.notify();
            _num_open_tasks--;
            return task;
        }

        ~Worker() {
            {
                auto lock = _mtx_bg_task.getLock();
                _bg_worker.stopWithoutWaiting();
            }
            _cond_var_bg_task.notify();
        }

    private:
        void runBackgroundWorker() {
            LOG(V4_VVER, "DCS start background worker\n");

            while(_bg_worker.continueRunning()) {
                
                // prevent busy wait
                _cond_var_bg_task.wait(_mtx_bg_task, 
                    [&]() {
                    return (!_bg_tasks.empty() && !_bg_tasks.back().finished);
                });

                // process unprocessed task
                auto lock = _mtx_bg_task.getLock();
                auto it = _bg_tasks.begin();
                while (it != _bg_tasks.end() && it->finished) ++it;
                if (it == _bg_tasks.end()) continue;
                BackgroundTask& task = *it;
                lock.unlock();

                // process different task types
                switch (task.type) {
                    case BackgroundTask::INSERT:
                        processInsertTask(task);
                        break;

                    case BackgroundTask::MERGE:
                        processMergeTask(task);
                        break;
                        
                    case BackgroundTask::REQUEST:
                        processRequestTask(task);
                        break;
                    default:
                        LOG(V1_WARN, "[WARN] DCS unrecognized task type %i!\n", task.type);
                        break;
                }

                task.finished = true;
            }
        }

        // insert received clauses in the form of a new slot into the database
        // this can also be an empty interval!
        void processInsertTask(BackgroundTask& task) {
            // task should contain only one interval
            assert(task.intervals.size() == 1);
            assert(task.clauses.size() == 1);

            auto interval = task.intervals.front();

            // only append length == 1 intervals
            assert(interval.second - interval.first == 1);

            // create new slot
            _storage_list.emplace_back(interval.first, interval.second, _params, _total_slot_capacity);
            StaticClauseStore<true>& cdb = _storage_list.back().cdb;

            // add clauses to the clause store
            auto [accepted, total] = addClausesToDatabase(cdb, task.clauses[0], interval.first, ClauseInsertionMode::INSERT);
            LOG(V4_VVER, "DCS added %i/%i clauses into slot [%i,%i)\n", accepted, total, interval.first, interval.second);

            // slots are not merged here but with separate task
            // TODO: check if merge can also done here because tasks are synced
        }

        // merge _log_slot_base slots together
        void processMergeTask(BackgroundTask& task) {
            assert(task.index != -1);

            // slot where everything is moved into
            auto into = _storage_list.begin();
            std::advance(into, task.index);
            auto from = _storage_list.begin();
            std::advance(from, task.index);

            int numAccepted = 0, numTotal = 0;

            for (int i = 1; i < _log_slot_base; i++) {
                // get position of next element
                std::advance(from, 1);

                // get clauses and insert them into "into"
                auto clauses = from->cdb.readBuffer();
                auto [accepted, total] = addClausesToDatabase(into->cdb, clauses, -1, ClauseInsertionMode::MERGE);
                numAccepted += accepted;
                numTotal += total;

                // update slot epochs
                into->epochEnd = from->epochEnd;
            }

            LOG(V4_VVER, "DCS accepted %i/%i clauses during %i iterations for merge at intex %i\n", numAccepted, numTotal, _log_slot_base-1, task.index);

            _storage_list.erase(std::next(into), std::next(from)); // half open range
        }

        void processRequestTask(BackgroundTask& task) {
            assert(task.intervals.size() == task.clauses.size());
            
            // for each requested interval, build the clause buffer
            // IMPORTANT: slots and intervals are always sorted!
            auto slot = _storage_list.begin();
            for (int i = 0; i < task.intervals.size(); i++) {

                // get matching 
                while (slot->epochBegin < task.intervals[i].first && slot != _storage_list.end()) {
                    std::advance(slot,1);
                }

                // assure the slots match
                if (slot->epochBegin != task.intervals[i].first || slot->epochEnd != task.intervals[i].second)
                    LOG(V1_WARN, "[WARN] DCS slots don't match!\n");

                // add clauses to task
                // TODO: select a weighted limit on the buffer!
                int totalCls = 0,  totalLits = 0;
                auto buffer = slot->cdb.exportBuffer(_total_slot_capacity, totalCls, totalLits);
                task.clauses[i] = std::move(buffer);
            }
        }

        enum ClauseInsertionMode {INSERT, MERGE};
        IntPair addClausesToDatabase(StaticClauseStore<true>& cdb, std::vector<int>& clauses, int epoch, ClauseInsertionMode mode) {

            // from HCS
            // Track each clause that is being deleted from the database to make room for a new one;
            // also erase each such clause from the filter table
            cdb.setClauseDeletionCallback([&](Mallob::Clause& cls) {
                ProducedClauseCandidate pcc(cls.begin, cls.size, cls.lbd, 0, epoch);
                _filter->erase(std::move(pcc));
            });

            // Iterate over all clauses to be added
            BufferReader reader = cdb.getBufferReader(clauses.data(), clauses.size());

            Mallob::Clause cls = reader.getNextIncomingClause();
            int numAccepted = 0, numTotal = 0;

            while (cls.begin != nullptr) {
                ProducedClauseCandidate pcc(cls.begin, cls.size, cls.lbd, 0, epoch);

                if (mode == INSERT) {
                    // attempt to add new clause
                    // check against clause filter (only insert if not present)
                    auto result = _filter->tryRegisterAndInsert(std::move(pcc), &cdb);
                    if (result == GenericClauseFilter::ADMITTED) numAccepted++;

                } else { // mode == merge
                    // clause is either merged or erased from the filter
                    bool accepted = cdb.addClause(cls);
                    if (accepted) {
                        numAccepted++;
                    } else {
                        _filter->erase(std::move(pcc));
                    }
                }
                numTotal++;
                cls = reader.getNextIncomingClause();
            }

            cdb.clearClauseDeletionCallbacks();
            return IntPair(numAccepted, numTotal);
        }
    };

// actual fields
private:
const int _log_slot_base;
const int _total_slot_capacity;
const int _max_eff_clause_length;

BaseSatJob *_job;
Worker _worker;
std::unique_ptr<JobTreeProgressSharer> _sharer;

int _last_epoch {0};
std::vector<IntPair> _missing_epoch_intervals;

public:
    DistributedClauseStorage(const Parameters& params, BaseSatJob* job, const int max_same_breadth_slots, const int bufferLimitCompensationFactor = 1) : 
         _log_slot_base(max_same_breadth_slots+1), 
         _total_slot_capacity(bufferLimitCompensationFactor * job->getBufferLimit(MyMpi::size(MPI_COMM_WORLD), false)),
         _max_eff_clause_length(params.strictClauseLengthLimit()),
         _job(job),
         _worker(_log_slot_base, params, _total_slot_capacity) {
            LOG(V4_VVER, "DCS Setup Distributed Clause Storage with slot capacity %i\n", _total_slot_capacity);
            _sharer.reset(new JobTreeProgressSharer(_job));
        }

    // reset progress sharer to current clause sharing epoch
    void resetProgressSharer(int epoch) {
	LOG(V4_VVER, "DCS reset progress sharer at epoch %i\n", epoch);
        _sharer->initialize(epoch);
    }


    // import clauses from clause sharing
    // gets called during every clause sharing iteration
    void importSharing(int epoch, std::vector<int>&& clauses) {

        // calculate new slot layout
        auto intervals = calculateIntervals(epoch);
        LOG(V5_DEBG, "DCS slot layout for epoch %i: %s\n", epoch, formatIntervals(intervals).c_str());

        // calculate necessary merges between _last_epoch and epoch
        auto merge_idx = calculateSlotMerges(_last_epoch, epoch);
        LOG(V5_DEBG, "DCS necessary merges in epoch %i→%i: %s\n", _last_epoch, epoch, formatMerges(merge_idx).c_str());

        // calculate necessary merges between _last_epoch and epoch
        auto merge_interv = calculateSlotMerges2(_last_epoch, epoch);
        LOG(V4_VVER, "DCS necessary merges in epoch %i→%i: %s\n", _last_epoch, epoch, formatMerges2(merge_interv).c_str());

        // fast-forward insert of empty slots for the missing intervals
        while (_last_epoch < epoch-1) {
            _last_epoch++;
            LOG(V4_VVER, "DCS insert [%i,%i) empty\n", _last_epoch, _last_epoch+1);
            _worker.addTask(BackgroundTask::INSERT, {IntPair(_last_epoch, _last_epoch+1)}, VecVec<int>(1));

            // this ensures that the missing intervals are always sorted
            _missing_epoch_intervals.emplace_back(IntPair(_last_epoch, _last_epoch+1));
        }

        // insert new set of clauses received from clause sharing
        /*
        TODO: select only a subset of clauses
        */
        LOG(V4_VVER, "DCS insert [%i,%i) buflen=%i\n", epoch, epoch+1, clauses.size());
        _worker.addTask(BackgroundTask::INSERT, {IntPair(epoch, epoch+1)}, {clauses});

        // perform merge operations AFTER the new slot has been added
        for (int i = 0; i < merge_idx.size(); i++) {
            LOG(V5_DEBG, "DCS perform merge %s\n", formatMerge2(merge_interv[i]).c_str());
            _worker.addTask(BackgroundTask::MERGE, merge_idx[i][0]); // only first index needed

            // update missing intervals according to merge operations in this epoch
            updateMissingIntervalsAfterMerge(merge_interv[i]);
        }

        _last_epoch = epoch;

        // finally request progress if missing
        // IMPORTANT: the missing intervals can already be requested even
        // if the worker is not finished, because the response is also a worker task
        // and is therefore only scheduled when all merge tasks are finished!
        // The same goes for the workers that respond to a request.
        requestMissingInterval();
    }

    // handle the request for an interval
    void handleIntervalRequestAggregation(int epoch, int senderId, JobTreeProgressSharer::Request&& request) {
        //LOG(V4_VVER, "DCS received request aggregation for epoch %i from worker %i\n", epoch, senderId);
        
        // add request to progress sharer
        _sharer->addChildRequest(request, senderId);
        _sharer->advance();
    }

    void handleIntervalRequestBroadcast(int epoch, int senderId, std::vector<int>& payload) {
        //LOG(V4_VVER, "DCS received request broadcast for epoch %i\n", epoch);
        
        // advance broadcasting
        _sharer->broadcastRequest(payload, senderId);

        // dont call `_sharer->advance() here because it is called when (1) an aggregation message comes in and`
        // (2) when the worker finished preparing the clauses 

        // get requested intervals
        JobTreeProgressSharer::Request req(payload);

        LOG(V5_DEBG, "DCS received request for intervals %s\n", req.formatIntervals().c_str());

        // ask worker to prepare clauses
        auto& intervals = req.getIntervals();
        auto length = intervals.size();
        _worker.addTask(BackgroundTask::REQUEST, std::move(intervals), VecVec<int>(length));
    }

    void handleIntervalResponseAggregation(int epoch, int senderId, JobTreeProgressSharer::Response&& response) {
        //LOG(V4_VVER, "DCS received response aggregation epoch %i from worker %i\n", epoch, senderId);
        
        // add child request and advance
        _sharer->addChildResponse(response, senderId);
        _sharer->advance();
    }

    void handleIntervalResponseBroadcast(int epoch, int senderId, std::vector<int>& payload) {
        //LOG(V4_VVER, "DCS received response broadcast\n");
        
        // advance broadcasting
        _sharer->broadcastResponse(payload, senderId);

        // get response
        JobTreeProgressSharer::Response res(payload);

        // ask worker to import clauses
        auto slots = res.getSlots();
        std::vector<IntPair> intervals;
        VecVec<int> clauses;
        for (auto slot : slots) {
            intervals.push_back(slot.interval);
            clauses.push_back(slot.clauses);
        }

        // don't import the clauses into the database, they are already present somewhere else
        
        // import the received clauses if interval is missing
        for (int i = 0; i < clauses.size(); i++) {
            bool contains = std::find(_missing_epoch_intervals.begin(), _missing_epoch_intervals.end(), intervals[i]) != _missing_epoch_intervals.end();
            if (!contains) continue;

            LOG(V4_VVER, "DCS digest historic clauses for interval [%i,%i) buflen=%i\n", intervals[i].first, intervals[i].second, clauses[i].size());
            _job->digestHistoricClauses(intervals[i].first, intervals[i].second, std::move(clauses[i]));
        }

        // update missing intervals
        for (auto interval : intervals) {
            updateMissingIntervalsAfterInsert(interval.first, interval.second);
        }
    }


    // process all finished tasks from the worker
    void handleFinishedTasks() {
        while (_worker.hasFinishedTask()) {

            auto task = _worker.getFinishedTask();

            if (task.type == BackgroundTask::REQUEST) {
                // prepared slots for sharing
                std::vector<int> budgets(task.intervals.size(), _total_slot_capacity);
                JobTreeProgressSharer::Response response(task.intervals, std::move(task.clauses), budgets, _max_eff_clause_length);

                LOG(V4_VVER, "DCS finished response creation for intervals %s buflen=%i\n", response.formatIntervals().c_str(), calcVecVecSize(task.clauses));
                
                // add response to job tree sharer
                _sharer->addOwnResponse(response);
                _sharer->advance();
                return;
            }
        }
    }

private:

    template<typename T>
    int calcVecVecSize(const VecVec<T>& data) {
        int res = 0;
        for (auto it = data.begin(); it != data.end(); ++it) {
            res += it->size();
        }

        return res;
    }

    // calculate the intervals for an epoch in the format
    // [1, next_slot, next_slot, ..., epoch+1]
    std::vector<int> calculateIntervals(int epoch) {
        int remaining = epoch;
        int current_epoch = 1;

        std::vector<int> result({current_epoch});

        // partition the epochs
        while (remaining != 0) {
            // find largest n-power that fits
            int new_length = static_cast<int>(std::pow(_log_slot_base, static_cast<int>(std::log(remaining) / std::log(_log_slot_base))));

            // update
            current_epoch += new_length;
            remaining -= new_length;
            result.push_back(current_epoch);
        }

        return result;
    }

    // calculate the necessary merges between oldEpoch and newEpoch in the format
    // [[i, j], [k, l], ...]
    // where (i,j) are the indices of the two slots to merge
    // if between only unit-length slots are added between oldEpoch and newEpoch
    VecVec<int> calculateSlotMerges(int oldEpoch, int newEpoch) {
        std::vector<int> slots_old = calculateIntervals(oldEpoch);

        VecVec<int> result;

        for (int i = oldEpoch+1; i <= newEpoch; i++) {
            // add new unit slot
            slots_old.push_back(i+1);

            // check for merges
            while(slots_old.size() > _log_slot_base) {

                const int size = slots_old.size();
                // check if the last base slots have same length
                const int diff1 = slots_old[size-1] - slots_old[size-2];
                const int diff2 = slots_old[size-1 - _log_slot_base+1] - slots_old[size-1 - _log_slot_base];

                if (diff1 == diff2) {

                    // add indices to result array
                    std::vector<int> idx(_log_slot_base);
                    std::iota(idx.begin(), idx.end(), size - _log_slot_base - 1);
                    result.push_back(std::move(idx));

                    // remove merged slots from the array
                    for (int i = 0; i < _log_slot_base; i++) {
                        slots_old.pop_back();
                    }
                    slots_old.push_back(i+1);
                } else {
                    break;
                }
            }
        }

        return result;
    }

    // calculate the necessary merges between oldEpoch and newEpoch in the format
    // [[i, j], [k, l], ...]
    // where (i,j) are the epochs of the two slots to merge
    // if between only unit-length slots are added between oldEpoch and newEpoch
    VecVec<IntPair> calculateSlotMerges2(int oldEpoch, int newEpoch) {
        std::vector<int> slots_old = calculateIntervals(oldEpoch);

        VecVec<IntPair> result;

        for (int i = oldEpoch+1; i <= newEpoch; i++) {
            // add new unit slot
            slots_old.push_back(i+1);

            // check for merges
            while(slots_old.size() > _log_slot_base) {

                const int size = slots_old.size();
                // check if the last base slots have same length
                const int diff1 = slots_old[size-1] - slots_old[size-2];
                const int diff2 = slots_old[size-1 - _log_slot_base+1] - slots_old[size-1 - _log_slot_base];

                if (diff1 == diff2) {

                    // add indices to result array
                    std::vector<IntPair> intervs;
                    for (int i = size-1 - _log_slot_base; i < size-1; i++)
                        intervs.push_back(IntPair(slots_old[i], slots_old[i+1]));

                    result.push_back(std::move(intervs));

                    // remove merged slots from the array
                    for (int i = 0; i < _log_slot_base; i++) {
                        slots_old.pop_back();
                    }
                    slots_old.push_back(i+1);
                } else {
                    break;
                }
            }
        }

        return result;
    }

    std::string formatIntervals(std::vector<int> intervals) {
        std::string out("[");

        for (int i = 0; i < intervals.size()-1; i++) {
            out += "[" + std::to_string(intervals[i]) + "," + std::to_string(intervals[i+1]) + ")";
        }
        out += "]";

        return out;
    }

    std::string formatMerges(VecVec<int> merges) {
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

    std::string formatMerges2(VecVec<IntPair> merges) {
        std::string out("[");

        for (auto merge : merges) {
            out += "{";
            for (auto idx : merge) {
                out += "(" + std::to_string(idx.first) + "," + std::to_string(idx.second) + "),";
            }
            out.pop_back();
            out += "}";
        }
        out += "]";

        return out;
    }

    std::string formatMerge(std::vector<int> merge) {
        std::string out("{");
        for (int i = 0; i < merge.size() - 1; i++) {
            out += std::to_string(merge[i]) + ",";
        }
        out += std::to_string(merge[merge.size()-1]) + "}";

        return out;
    }

    std::string formatMerge2(std::vector<IntPair> merge) {
        std::string out("{");
        for (int i = 0; i < merge.size() - 1; i++) {
            out += "[" + std::to_string(merge[i].first) + "," + std::to_string(merge[i].second) + "),";
        }
        out += "[" + std::to_string(merge[merge.size()-1].first) + "," + std::to_string(merge[merge.size()-1].second) + ")}";

        return out;
    }


    // update the missing intervals after inserting an interval
    void updateMissingIntervalsAfterInsert(int epochBegin, int epochEnd) {
        for (auto it = _missing_epoch_intervals.begin(); it != _missing_epoch_intervals.end(); ++it) {
            auto& [intBegin, intEnd] = *it;

            // check if this closes the intrval
            if (intBegin == epochBegin && intEnd == epochEnd) {
                LOG(V4_VVER, "DCS remove [%i,%i) from missing intervals\n", epochBegin, epochEnd);
                _missing_epoch_intervals.erase(it);
                return;
            }
        }

        // the interval should always close a hole!
        LOG(V5_DEBG, "DCS received interval [%i,%i) that was not missing\n", epochBegin, epochEnd);
    }

    // update the missing intervals after one merge operation
    // currently shitty implementation but arrays are usually small
    // _missing_epoch_intervals stays sorted
    // if a missing interval is merged with an interval that is not missing, the merged interval is marked as "missing"
    void updateMissingIntervalsAfterMerge(std::vector<IntPair> merges) {
        auto first = merges.front();
        auto last = merges.back();

        // find smallest match
        int match1 = -1;
        for (int i = _missing_epoch_intervals.size()-1; i >= 0; i--) {
            if (_missing_epoch_intervals[i].first >= first.first && _missing_epoch_intervals[i].second <= last.second){
                match1 = i;
            }
        }

        // find largest match
        int match2 = -1;
        for (int i = 0; i < _missing_epoch_intervals.size(); i++) {
            if (_missing_epoch_intervals[i].first >= first.first && _missing_epoch_intervals[i].second <= last.second){
                match2 = i;
            }
        }

        // replace the elements
        if (match1 != -1 && match2 != -1) {
            _missing_epoch_intervals.emplace(_missing_epoch_intervals.begin() + match1, IntPair(first.first, last.second));
            _missing_epoch_intervals.erase(_missing_epoch_intervals.begin() + match1+1, _missing_epoch_intervals.begin() + match2+2);
        }
    }

    // update missing intervals based on incoming interval
    // if an incoming interval creates a hole, add that hole to the missing intervals list
    // -- HCS implementation: request the largest interval possible
    // -- DCS implementation requests only logarithmic intervals
    //void updateMissingIntervals(int epochBegin, int epochEnd) {
    
    //    // does this close an existing hole?
    //    for (auto it = _missing_epoch_intervals.begin(); it != _missing_epoch_intervals.end(); ++it) {
    //        auto& [iBegin, iEnd] = *it;
    //        if (epochBegin <= iBegin && epochEnd >= iEnd) {
    //            // full match: delete missing interval
    //            LOG(V4_VVER, "DCS close full hole with interval [%i,%i)\n", epochBegin, epochEnd);
    //            it = _missing_epoch_intervals.erase(it);
    //            --it;
    //        } else if (epochBegin <= iBegin && epochEnd > iBegin && epochEnd < iEnd) {
    //            // left-end match: reduce missing interval to its right part
    //            LOG(V4_VVER, "DCS close hole left with interval [%i,%i)\n", epochBegin, epochEnd);
    //            iBegin = epochEnd;
    //        } else if (epochBegin > iBegin && epochBegin < iEnd && epochEnd >= iEnd) {
    //            // right-end match: reduce missing interval to its left part
    //            LOG(V4_VVER, "DCS close hole right with interval [%i,%i)\n", epochBegin, epochEnd);
    //            iEnd = epochBegin;
    //        } else if (iBegin < epochBegin && epochEnd < iEnd) {
    //            // match in the middle: separate interval into two smaller ones
    //            LOG(V4_VVER, "DCS close hole mid with interval [%i, %i)\n", epochBegin, epochEnd);
    //            IntPair secondInterval = {epochEnd, iEnd};
    //            // insert first new interval
    //            it = _missing_epoch_intervals.insert(it, IntPair(iBegin, epochBegin));
    //            // go to second (existing) interval
    //            ++it;
    //            // overwrite with new bounds
    //            *it = secondInterval;
    //        }
    //    }

    //    // are we creating a new hole between the last epoch and the (first) received epoch?
    //    if (epochBegin > _last_epoch+1) {
    //        // add to missing epoch intervals
    //        if (!_missing_epoch_intervals.empty() && _missing_epoch_intervals.back().second == epochBegin-1) {
    //            // add to existing interval
    //            LOG(V4_VVER, "DCS extend hole\n");
    //            _missing_epoch_intervals.back().second++;
    //        } else {
    //            // add new interval
    //            LOG(V4_VVER, "DCS add hole\n");
    //            _missing_epoch_intervals.emplace_back(_last_epoch+1, epochBegin);
    //        }
    //    }

    //    printMissingIntervals();
    //}

    void printMissingIntervals() {
        std::string missingIntervals;
        for (auto& [begin, end] : _missing_epoch_intervals) 
            missingIntervals += "[" + std::to_string(begin) + "," + std::to_string(end) + ") ";
        if (!missingIntervals.empty())
            LOG(V4_VVER, "DCS missing %s\n", missingIntervals.c_str());
    }

    void requestMissingInterval() {
        printMissingIntervals();

        // request a missing interval
        if (!_missing_epoch_intervals.empty()) {
            
            // add missing interval to request and advance request
            JobTreeProgressSharer::Request req;
            for (auto interval : _missing_epoch_intervals)

                // _missing_epoch_intervals is sorted! → request is also sorted!
                req.appendInterval(IntPair(interval.first, interval.second));

            _sharer->addOwnRequest(req);
            _sharer->advance();

        // no interval to request, send empty message for aggregation
        } else {

            // add default request and advance
            JobTreeProgressSharer::Request req;
            _sharer->addOwnRequest(req);
            _sharer->advance();
        }
    }
};
