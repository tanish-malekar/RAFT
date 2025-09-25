#pragma once

#include "__dep__.h"
#include "constants.h"
#include "../rcc/graph.h"
#include "../rcc/graph_marshaler.h"
#include "../command.h"
#include "deptran/procedure.h"
#include "../command_marshaler.h"
#include "raft_rpc.h"
#include "server.h"
#include "macros.h"

namespace janus {

class RaftServiceImpl : public RaftService {
 public:
  // Frame::CreateRpcServices gives us TxLogServer*, so accept that and cast.
  explicit RaftServiceImpl(TxLogServer* sched) {
    svr_ = dynamic_cast<RaftServer*>(sched);
    verify(svr_ != nullptr);
  }

  RpcHandler(RequestVote, 4,
             const uint64_t&, arg_term,
             const uint64_t&, arg_candidate_id,
             uint64_t*,      ret_term,
             bool_t*,        vote_granted) {
    svr_->OnRequestVote(arg_term, arg_candidate_id, ret_term, vote_granted);
  }

  RpcHandler(AppendEntries, 4,
             const uint64_t&, leader_term,
             const uint64_t&, leader_id,
             uint64_t*,      ret_term,
             bool_t*,        followerAppendOK) {
    svr_->OnEmptyAppendEntries(leader_term, leader_id, ret_term, followerAppendOK);
  }

  RpcHandler(HelloRpc, 2, const string&, req, string*, res) {
    *res = "world";
  };

 private:
  RaftServer* svr_ = nullptr;
};

} // namespace janus
