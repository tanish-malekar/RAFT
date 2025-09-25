#include "commo.h"
#include "../rcc/graph.h"
#include "../rcc/graph_marshaler.h"
#include "../command.h"
#include "../procedure.h"
#include "../command_marshaler.h"
#include "raft_rpc.h"
#include "macros.h"
#include "server.h"

namespace janus {

RaftCommo::RaftCommo(PollMgr* poll) : Communicator(poll) {}

void RaftCommo::SendRequestVote(parid_t par_id,
                                siteid_t from_site_id,
                                siteid_t to_site_id,
                                uint64_t term) {
  (void)par_id; (void)from_site_id;
  auto it = rpc_clients_.find(to_site_id);
  if (it == rpc_clients_.end()) return;
  RaftProxy proxy(it->second.get());

  // RequestVote(term, candidateId | returns current_term, vote_granted)
  auto cb = [this, to_site_id](rrr::Future* fu){
    auto& m = fu->get_reply();
    rrr::i64 cur_term = 0;
    rrr::i8 vote = 0;
    m >> cur_term;
    m >> vote;
    auto svr = static_cast<RaftServer*>(rep_sched_);
    if (svr) {
      svr->OnRequestVoteReply((uint64_t)cur_term, vote != 0, to_site_id);
    }
#ifdef RAFT_TEST_CORO
    { std::lock_guard<std::recursive_mutex> __lk__(rpc_mtx_); rpc_count_++; }
#endif
    rrr::Future::safe_release(fu);
  };
  auto __fu__ = proxy.async_RequestVote(term, (uint64_t)loc_id_, rrr::FutureAttr(cb));
  if (!__fu__) return;
}

void RaftCommo::SendEmptyAppendEntries(parid_t par_id,
                                       siteid_t from_site_id,
                                       siteid_t to_site_id,
                                       uint64_t term) {
  (void)par_id; (void)from_site_id;
  auto it = rpc_clients_.find(to_site_id);
  if (it == rpc_clients_.end()) return;
  RaftProxy proxy(it->second.get());
  // AppendEntries(term, leaderId | returns current_term, followerAppendOK)
  auto __fu__ = proxy.async_AppendEntries(term, (uint64_t)loc_id_);
#ifdef RAFT_TEST_CORO
  { std::lock_guard<std::recursive_mutex> __lk__(rpc_mtx_); rpc_count_++; }
#endif
  rrr::Future::safe_release(__fu__);
}

Future*
RaftCommo::SendString(parid_t par_id, siteid_t site_id, const string& msg, string* /*res*/) {
  (void)par_id;
  auto it = rpc_clients_.find(site_id);
  if (it == rpc_clients_.end()) return nullptr;
  RaftProxy proxy(it->second.get());
  return proxy.async_HelloRpc(msg);
}

} // namespace janus
