#include "../marshallable.h"
#include "../constants.h"
#include "../rcc/graph.h"
#include "../command.h"
#include "deptran/procedure.h"
#include "../command_marshaler.h"
#include "raft_rpc.h"
#include "server.h"
#include "service.h"
#include "macros.h"

namespace janus {

// RequestVote(term, candidate_id | current_term, vote_granted)
void RaftServiceImpl::HandleRequestVote(const uint64_t& arg_term,
                                        const uint64_t& arg_candidate_id,
                                        uint64_t* ret_term,
                                        bool_t* vote_granted,
                                        rrr::DeferredReply* defer) {
  svr_->OnRequestVote(arg_term, arg_candidate_id, ret_term, vote_granted);
  defer->reply();
}

// AppendEntries(leader_term, leader_id | current_term, followerAppendOK)
// (Part 1A: heartbeat only)
void RaftServiceImpl::HandleAppendEntries(const uint64_t& leader_term,
                                          const uint64_t& leader_id,
                                          uint64_t* ret_term,
                                          bool_t* followerAppendOK,
                                          rrr::DeferredReply* defer) {
  svr_->OnEmptyAppendEntries(leader_term, leader_id, ret_term, followerAppendOK);
  defer->reply();
}

// Demo RPC
void RaftServiceImpl::HandleHelloRpc(const std::string& req,
                                     std::string* res,
                                     rrr::DeferredReply* defer) {
  (void)req;
  *res = "world";
  defer->reply();
}

} // namespace janus
