#pragma once

#include "app/sat/job/base_sat_job.hpp"
#include "app/sat/job/job_tree_progress_sharer.hpp"
#include "data/job_transfer.hpp"
#include "util/logger.hpp"
#include "util/sys/background_worker.hpp"
#include "util/sys/threading.hpp"
#include <list>
#include <memory>
#include <numeric>
#include <string>
#include <vector>

template<typename T> using VecVec = std::vector<std::vector<T>>;

class DistributedClauseStorage {

private:

    // from HCS
    struct BackgroundTask {
        enum Type {INSERT, INSERT_EMPTY, MERGE, REQUEST} type;

        // for INSERT and REQUEST
        std::vector<IntPair> intervals;
        VecVec<int> clauses; // this maybe changes later

        // for MERGE
        std::vector<int> indices;

        bool finished {false};

        BackgroundTask(Type type, std::vector<IntPair>&& intervals, VecVec<int>&& clauses) : 
            type(type), intervals(intervals), clauses(clauses) {}

        BackgroundTask(Type type, std::vector<int>&& indices) : 
            indices(indices) {}
    };

    // subclass worker for performing all data and request processing in the background
    class Worker {

    private:
        // slot structure containing the clauses for one epoch interval
        // [i, j)
        struct Slot {
            int epochBegin;
            int epochEnd;
            Slot(int epochBegin, int epochEnd, int max_same_breadth_slots) : 
                epochBegin(epochBegin), epochEnd(epochEnd) {}
        };

        std::list<Slot> _storage_list;

        ConditionVariable _cond_var_bg_task;
        Mutex _mtx_bg_task;
        std::list<BackgroundTask> _bg_tasks;
        BackgroundWorker _bg_worker;
        int _num_open_tasks {0};

    public:
        Worker() {
            _bg_worker.run([this]() {runBackgroundWorker();});
        }

        void addTask(BackgroundTask::Type type, std::vector<IntPair>&& intervals, VecVec<int>&& clauses) {
            // make sure the background worker is not running
            {
                auto lock = _mtx_bg_task.getLock();
                _bg_tasks.emplace_back(type, std::move(intervals), std::move(clauses));
            }
            _cond_var_bg_task.notify();
            _num_open_tasks++;
        }

        void addTask(BackgroundTask::Type type, std::vector<int>&& indices) {
            // make sure the background worker is not running
            {
                auto lock = _mtx_bg_task.getLock();
                _bg_tasks.emplace_back(type, std::move(indices));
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
                    /*
                    TODO: do work
                    */
                    default:
                        break;
                }

                task.finished = true;
            }
        }
    };

// actual fields
private:
const int _log_slot_base {2};

BaseSatJob *_job;
Worker _worker;
std::unique_ptr<JobTreeProgressSharer> _sharer;

int _last_epoch {0};
std::vector<IntPair> _missing_epoch_intervals;

public:
    DistributedClauseStorage(BaseSatJob* job, int max_same_breadth_slots) : 
         _log_slot_base(max_same_breadth_slots+1), _job(job) {
            LOG(V4_VVER, "DCS Setup Distributed Clause Storage\n");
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
        LOG(V4_VVER, "DCS slot layout for epoch %i: %s\n", epoch, formatIntervals(intervals).c_str());

        // calculate necessary merges between _last_epoch and epoch
        auto merge_idx = calculateSlotMerges(_last_epoch, epoch);
        LOG(V4_VVER, "DCS necessary merges in epoch %i: %s\n", epoch, formatMerges(merge_idx).c_str());

        // calculate necessary merges between _last_epoch and epoch
        auto merge_interv = calculateSlotMerges2(_last_epoch, epoch);
        LOG(V4_VVER, "DCS necessary merges in epoch %i: %s\n", epoch, formatMerges2(merge_interv).c_str());

        // fast-forward insert of empty slots for the missing intervals
        while (_last_epoch < epoch-1) {
            _last_epoch++;
            LOG(V4_VVER, "DCS insert [%i,%i) empty\n", _last_epoch, _last_epoch+1);
            _worker.addTask(BackgroundTask::INSERT_EMPTY, {IntPair(_last_epoch, _last_epoch+1)}, {});

            // this ensures that the missing intervals are always sorted
            _missing_epoch_intervals.emplace_back(IntPair(_last_epoch, _last_epoch+1));
        }

        // insert new set of clauses received from clause sharing
        LOG(V4_VVER, "DCS insert [%i,%i) buflen=%i\n", epoch, epoch+1, clauses.size());
        _worker.addTask(BackgroundTask::INSERT, {IntPair(epoch, epoch+1)}, {clauses});

        // perform merge operations AFTER the new slot has been added
        for (int i = 0; i < merge_idx.size(); i++) {
            LOG(V4_VVER, "DCS perform merge %s\n", formatMerge2(merge_interv[i]).c_str());
            _worker.addTask(BackgroundTask::MERGE, std::move(merge_idx[i]));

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

    // handle the request for a interval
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

        LOG(V4_VVER, "DCS received request for intervals %s\n", req.formatIntervals().c_str());

        // ask worker to prepare clauses
        _worker.addTask(BackgroundTask::REQUEST, std::move(req.getIntervals()), VecVec<int>());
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

        // probably don't import these clauses because they are already presend elsewhere
        //_worker.addTask(BackgroundTask::INSERT, std::move(intervals), std::move(clauses));

        // update missing intervals
        for (auto interval : intervals) {
            updateMissingIntervalsAfterInsert(interval.first, interval.second);
        }
    }


    // process all finished tasks from the worker
    void handleFinishedTasks() {
        while (_worker.hasFinishedTask()) {

            auto task = _worker.getFinishedTask();

            if (task.type == BackgroundTask::INSERT) {
                /*
                TODO
                */
                return;
            } 

            if (task.type == BackgroundTask::REQUEST) {
                // prepared slots for sharing
                JobTreeProgressSharer::Response response(task.intervals, task.clauses);

                LOG(V4_VVER, "DCS finished response creation for intervals %s\n", response.formatIntervals().c_str());
                
                // add response to job tree sharer
                _sharer->addOwnResponse(response);
                _sharer->advance();
                return;
            }

            if (task.type == BackgroundTask::INSERT_EMPTY) {
                /*
                TODO
                */
                return;
            }

            if (task.type == BackgroundTask::MERGE) {
                /*
                TODO
                */
                return;
            }
        }
    }

private:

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
        LOG(V1_WARN, "[WARN] DCS tried insert interval [%i,%i) but was not missing!\n", epochBegin, epochEnd);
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
