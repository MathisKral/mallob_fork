#pragma once

#include "app/sat/job/base_sat_job.hpp"
#include "app/sat/sharing/buffer/buffer_merger.hpp"
#include "app/sat/sharing/buffer/buffer_reader.hpp"
#include "comm/job_tree_snapshot.hpp"
#include "comm/msgtags.h"
#include "data/job_transfer.hpp"
#include "util/logger.hpp"
#include "util/params.hpp"
#include <algorithm>
#include <cassert>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#define PROGRESS_SHARER_SEPERATOR -9999


// class for aggregating and broadcasting progress requests and responses
class JobTreeProgressSharer {

private:
    enum Stage {REQUEST_AGGREGATION, REQUEST_BROADCAST, RESPONSE_AGGREGATION, RESPONSE_BROADCAST, DONE};

public:
    // request structure that is beeing aggregated and broadcastet between all workers
    class Request {
    private:
        std::vector<IntPair> intervals;
        std::vector<int> requests;

    public:

        // default constructor
        Request() = default;

        Request (std::vector<int>& payload) {
            int sep1_idx = -1, sep2_idx = -1;
            for (int i = 0; i < payload.size(); ++i) {
                if (payload[i] != PROGRESS_SHARER_SEPERATOR) {
                    continue;
                } else if (sep1_idx == -1) {
                    sep1_idx = i;
                    continue;
                } else if (sep2_idx == -1) {
                    sep2_idx = i;
                            return;}
            }

            // decode intervals
            assert(sep1_idx % 2 == 0);
            for (int i = 0; i < sep1_idx; i+=2) {
                intervals.push_back(IntPair(
                    payload[i],
                    payload[i+1]
                ));
            }

            // decode requests
            for (int i = sep1_idx+1; i < payload.size(); ++i) {
                requests.push_back(payload[i]);
            }
        }


        std::vector<int> encode() {
            std::vector<int> result;

            // encode intervals
            for (auto [intervBegin, intervEnd] : intervals) {
                result.push_back(intervBegin);
                result.push_back(intervEnd);
            }
            result.push_back(PROGRESS_SHARER_SEPERATOR);

            // encode number of requests for each interval
            for (auto req : requests) {
                result.push_back(req);
            }
            
            return result;
        }


        // add one interval to the request
        void appendInterval(IntPair&& interval) {
            intervals.push_back(interval);
            requests.push_back(1);
        }

        void merge(Request other) {
            std::vector<IntPair> result_intervals;
            std::vector<int> result_requests;

            int i = 0, j = 0;
            while (i < intervals.size() || j < other.intervals.size()) {
                if (i >= intervals.size()) {
                    result_intervals.push_back(other.intervals[j]);
                    result_requests.push_back(other.requests[j]);
                    j++;

                } else if (j >= other.intervals.size()) {
                    result_intervals.push_back(intervals[i]);
                    result_requests.push_back(requests[i]);
                    i++;

                } else if (intervals[i] == other.intervals[j]) {
                    result_intervals.push_back(std::move(intervals[i]));
                    result_requests.push_back(requests[i] + other.requests[j]);
                    i++;
                    j++;

                } else if (intervals[i].first < other.intervals[j].first) {
                    result_intervals.push_back(std::move(intervals[i]));
                    result_requests.push_back(requests[i]);
                    i++;

                } else {
                    result_intervals.push_back(std::move(other.intervals[j]));
                    result_requests.push_back(other.requests[j]);
                    j++;
                }
            }

            intervals = result_intervals;
            requests = result_requests;
        }

        std::string formatIntervals() {

	        if (intervals.size() == 0)
	            return std::string("[ ]");

            std::string out("[ ");

            auto it = intervals.begin();
            while (it < intervals.end()-1) {
                out += "[";
                out += std::to_string(it->first);
                out += ", ";
                out += std::to_string(it->second);
                out += "), ";
                it++;
            }
            out += "[";
      	    out += std::to_string(it->first);
            out += ", ";
	        out += std::to_string(it->second);
      	    out += ")";
            out += " ]";

            return out;
        }

        std::vector<IntPair>& getIntervals() {
            return intervals;
        }
    };

    // response structure that is aggregated and broadcasted along the tree
    class Response {
    private:
        struct Slot {
            IntPair interval;
            int max_lit_budget {-1};
            std::vector<int> clauses; 

            Slot() = default;
            Slot(int maxLitBudget) : max_lit_budget(maxLitBudget){}
        };

    private:
        int _max_eff_clause_length {0};
        std::vector<Slot> slots;

    public:

        // default constructor
        Response() = default;

        Response(const std::vector<IntPair>& intervals, std::vector<std::vector<int>>&& clauses, const std::vector<int>& budgets, int maxEffectiveClauseLength) :
            _max_eff_clause_length(maxEffectiveClauseLength) {
            assert(intervals.size() == clauses.size());
            assert(intervals.size() == budgets.size());

            for (int i = 0; i < intervals.size(); ++i) {
                Slot slot(budgets[i]);

                slot.interval = intervals[i];
                
                // add clauses to the response
                // make sure that the literal limit is kept
                BufferReader reader(clauses[i].data(), clauses[i].size(), _max_eff_clause_length, false);
                BufferMerger merger(budgets[i], _max_eff_clause_length, 0, false);
                merger.add(std::move(reader));
                
                slot.clauses = merger.mergeDiscardingExcess();
                slots.push_back(std::move(slot));
            }
        }

        Response(std::vector<int>& payload) {
            _max_eff_clause_length = payload[0];

            // return if there are no slots
            if(payload.size() == 1)
                return;

            int current_min = 1;
            int current_max = 1;
            while (true) {
                Slot slot;

                while (payload[current_max] != PROGRESS_SHARER_SEPERATOR)
                    current_max++;

                // decode interval
                slot.interval = IntPair(
                    payload[current_min],
                    payload[current_min+1]
                );

                // decode capacity
                slot.max_lit_budget = payload[current_min+2];

                // advance "pointer"
                current_min = current_max+1;
                current_max++;
                while (payload[current_max] != PROGRESS_SHARER_SEPERATOR)
                    current_max++;

                // decode clauses
                for (int i = current_min; i < current_max; i++) {
                    slot.clauses.push_back(payload[i]);
                }

                // push back slot
                slots.push_back(std::move(slot));

                if (current_max == payload.size()-1)
                    break;

                // prepare for next iteration
                current_min = current_max+1;
                current_max++;
            }
        }

        std::vector<int> encode() {

            // first encode max clause length
            std::vector<int> out(1, _max_eff_clause_length);

            // encode every slot
            for (auto slot : slots) {

                // slot interval
                out.push_back(slot.interval.first);
                out.push_back(slot.interval.second);

                // slot capacity
                out.push_back(slot.max_lit_budget);
                out.push_back(PROGRESS_SHARER_SEPERATOR);
                
                for (auto clause : slot.clauses) {
                    out.push_back(clause);
                }
                out.push_back(PROGRESS_SHARER_SEPERATOR);
            }

            return out;
        }

        void merge(Response& other) {

            // if response is empty, just add everything from the other response
            // the other response must not be empty!
            if (slots.size() == 0) {
                _max_eff_clause_length = other._max_eff_clause_length;
                slots = std::move(other.slots);
                return;
            }

            // merge slots
            for (int i = 0; i < slots.size(); ++i) {
                mergeSlots(slots[i], other.slots[i]);
            }
        }

        std::vector<Slot>& getSlots() {
            return slots;
        }

        std::string formatIntervals() {

            if (slots.size() == 0)
                return std::string("[ ]");

            
            std::string out("[ ");

            auto it = slots.begin();
            while (it < slots.end()-1) {
                out += "[";
                out += std::to_string(it->interval.first);
                out += ", ";
                out += std::to_string(it->interval.second);
                out += "), ";
                it++;
            }
            out += "[";
      	    out += std::to_string(it->interval.first);
            out += ", ";
	        out += std::to_string(it->interval.second);
      	    out += ")";
            out += " ]";

            return out;
        }

    private:

        // merge "second" slot into "first"
        void mergeSlots(Slot& first, Slot& second) {
            if (first.interval != second.interval) 
                LOG(V1_WARN, "[WARN] DCS response slot merge on wrong slots!\n");

            assert(first.max_lit_budget == second.max_lit_budget);

            // build result slot
            BufferMerger merger(first.max_lit_budget, _max_eff_clause_length, 0, false);
            BufferReader reader1(first.clauses.data(), first.clauses.size(), _max_eff_clause_length, false);
            BufferReader reader2(second.clauses.data(), second.clauses.size(), _max_eff_clause_length, false);
            merger.add(std::move(reader1));
            merger.add(std::move(reader2));

            std::vector<int> excess;
            first.clauses = merger.mergePreservingExcess(excess);
            LOG(V4_VVER, "DCS merge slot for interval [%i,%i) with excess buflen=%i\n", first.interval.first, first.interval.second, excess.size());
        }
    };


private:
    int _epoch {0};
    Stage _stage {DONE};

    JobTreeSnapshot _treeSnapshot;
    BaseSatJob* _job;

    std::pair<bool, bool> _received_child_elems;
    bool _received_own_elems {false};

    JobMessage _default_msg;

    Request _current_request;
    Response _current_response;

public:
    JobTreeProgressSharer(BaseSatJob* job) :
        _job(job) {
        _default_msg = JobMessage(
            _job->getId(), _job->getActorContextId(), 
            _job->getRevision(), _epoch, MSG_REQUEST_HISTORIC_CLAUSES_AGGREGATE
        );
    }

    // initialize for a new epoch
    void initialize(int epoch) {
        if (_stage != DONE) {
            LOG(V1_WARN, "[WARN] DCS ProgressSharer initialized but not finished!\n");
        }

        // get job tree snapshot
        _treeSnapshot = _job->getJobTree().getSnapshot();

	    LOG(V4_VVER, "DCS progress sharer %i, %i \n", _treeSnapshot.leftChildIndex, _treeSnapshot.rightChildIndex);

        // reset default message
        _epoch = epoch;
        _default_msg = JobMessage(
            _job->getId(), _job->getActorContextId(),
            _job->getRevision(), _epoch, MSG_REQUEST_HISTORIC_CLAUSES_AGGREGATE
        );

        _received_child_elems = std::pair<bool, bool>(
            _treeSnapshot.leftChildIndex == -1,
            _treeSnapshot.rightChildIndex == -1
        );
        _received_own_elems = false;
        _current_request = Request();
        _current_response = Response();

        _stage = REQUEST_AGGREGATION;
    }

    void addOwnRequest(Request request) {
        if (_stage != REQUEST_AGGREGATION) {
            LOG(V1_WARN, "[WARN] DCS request aggregation tried to add request but was in wrong stage!\n");
        } else {
            LOG(V4_VVER, "DCS adding own workers request\n");
        }

        _current_request.merge(request);
        _received_own_elems = true;
    }

    void addChildRequest(Request request, int senderId) {
        if (_stage != REQUEST_AGGREGATION) {
            LOG(V1_WARN, "[WARN] DCS request aggregation tried to add request but was in wrong stage!\n");
        }

        // check senderId
        if (senderId == _treeSnapshot.leftChildIndex) {
            if (_received_child_elems.first) {
                LOG(V1_WARN, "[WARN] DCS request aggregation tried to add child element that is already existent!\n");
            } else {
                _current_request.merge(request);
                _received_child_elems.first = true;
            }
        } else if (senderId == _treeSnapshot.rightChildIndex) {
            if (_received_child_elems.second) {
                LOG(V1_WARN, "[WARN] DCS request aggregation tried to add child element that is already existent!\n");
            } else {
                _current_request.merge(request);
                _received_child_elems.second = true;
            }
        } else {
            LOG(V1_WARN, "[WARN] DCS request aggregation got request from wrong worker id!\n");
        }
    }

    void broadcastRequest(std::vector<int>& payload, int senderId) {
        if (_stage != REQUEST_BROADCAST) {
            LOG(V1_WARN, "[WARN] DCS request broadcast but in wrong stage!\n");
            return;
        }

        if (senderId != _treeSnapshot.parentIndex && senderId != _treeSnapshot.index) {
            LOG(V1_WARN, "[WARN] DCS revceived request broadcast message from wrong worker %i => %i", senderId, _treeSnapshot.parentIndex);
            return;
        }

        JobMessage& msg = _default_msg;
        msg.payload = payload;
        msg.tag = MSG_REQUEST_HISTORIC_CLAUSES_BROADCAST;
        _treeSnapshot.sendToAnyChildren(msg, MSG_SEND_APPLICATION_MESSAGE);

        _stage = RESPONSE_AGGREGATION;
    }

    void addOwnResponse(Response response) {
        if (_stage != RESPONSE_AGGREGATION) {
            LOG(V1_WARN, "[WARN] DCS response aggregation tried but in wrong stage!\n");
            return;
        }

        _current_response.merge(response);
        _received_own_elems = true;
    }

    void addChildResponse(Response response, int senderId) {
        if (_stage != RESPONSE_AGGREGATION) {
            LOG(V1_WARN, "[WARN] DCS response aggregation received child response but in wrong stage!\n");
            return;
        }

        if (senderId == _treeSnapshot.leftChildIndex) {
            if (_received_child_elems.first) {
                LOG(V1_WARN, "[WARN] DCS response aggregation tried to add child element that is already existent!\n");
            } else {
                _current_response.merge(response);
                _received_child_elems.first = true;
            }
        } else if (senderId == _treeSnapshot.rightChildIndex) {
            if (_received_child_elems.second) {
                LOG(V1_WARN, "[WARN] DCS response aggregation tried to add child element that is already existent!\n");
            } else {
                _current_response.merge(response);
                _received_child_elems.second = true;
            }
        } else {
            LOG(V1_WARN, "[WARN] DCS response aggregation got response from wrong worker id!\n");
        }
    }

    void broadcastResponse(std::vector<int>& payload, int senderId) {
        if (_stage != RESPONSE_BROADCAST) {
            LOG(V1_WARN, "[WARN] DCS response broadcast but in wrong stage!\n");
            return;
        }

        if (senderId != _treeSnapshot.parentIndex && senderId != _treeSnapshot.index) {
            LOG(V1_WARN, "[WARN] DCS revceived response broadcast message from wrong worker %i => %i\n", senderId, _treeSnapshot.parentIndex);
            return;
        }

        JobMessage& msg = _default_msg;
        msg.payload = payload;
        msg.tag = MSG_FORWARD_HISTORIC_CLAUSES_BROADCAST;
        _treeSnapshot.sendToAnyChildren(msg, MSG_SEND_APPLICATION_MESSAGE);

        _stage = DONE;
    }

    // advance aggregation or broadcasting stage and send messages to parent or children respectively
    void advance() {

        // in request aggregation stage and all necessary requests received
        if (_stage == REQUEST_AGGREGATION
            && _received_own_elems
            && _received_child_elems.first
            && _received_child_elems.second
        ) {

            // now in request broadcast stage
            _stage = REQUEST_BROADCAST;

            JobMessage& msg = _default_msg;
            msg.payload = _current_request.encode();

            // if root node, start broadcast
            if (_treeSnapshot.index == 0) {
                LOG(V4_VVER, "DCS request aggregation finished on root node, starting broadcast\n");
                LOG(V4_VVER, "DCS request intervals: %s\n", _current_request.formatIntervals().c_str());

                msg.tag = MSG_REQUEST_HISTORIC_CLAUSES_BROADCAST;
                _treeSnapshot.sendToSelf(msg, MSG_SEND_APPLICATION_MESSAGE);
            } else {
                //LOG(V4_VVER, "DCS request aggregation finished on worker %i, sending request to parent\n", _treeSnapshot.index);

                msg.tag = MSG_REQUEST_HISTORIC_CLAUSES_AGGREGATE;
                _treeSnapshot.sendToParent(msg, MSG_SEND_APPLICATION_MESSAGE);
            }

            // reset received elems variables
            _received_own_elems = false;
            _received_child_elems = std::pair<bool, bool>(
                _treeSnapshot.leftChildIndex == -1,
                _treeSnapshot.rightChildIndex == -1
            );

            return;
        }

        // in response aggregation stage and all necessary responses received
        if (_stage == RESPONSE_AGGREGATION
            && _received_own_elems
            && _received_child_elems.first
            && _received_child_elems.second
        ) {

            // now in Response broadcast stage
            _stage = RESPONSE_BROADCAST;

            JobMessage& msg = _default_msg;
            msg.payload = _current_response.encode();

            // if root node, start broadcast
            if (_treeSnapshot.index == 0) {
                LOG(V4_VVER, "DCS response aggregation finished on root node, starting broadcast\n");
                LOG(V4_VVER, "DCS response intervals: [ %s ]\n", _current_response.formatIntervals().c_str());

                msg.tag = MSG_FORWARD_HISTORIC_CLAUSES_BROADCAST;
                _treeSnapshot.sendToSelf(msg, MSG_SEND_APPLICATION_MESSAGE);
            } else {
                //LOG(V4_VVER, "DCS response aggregation finished on worker %i, sending response to parent\n", _treeSnapshot.index);

                msg.tag = MSG_FORWARD_HISTORIC_CLAUSES_AGGREGATE;
                _treeSnapshot.sendToParent(msg, MSG_SEND_APPLICATION_MESSAGE);
            }

            return;
        }
    }
};
