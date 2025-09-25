#pragma once

#include "../__dep__.h"
#include "../constants.h"
#include "../communicator.h"

namespace janus {

class RaftCommo : public Communicator {
 public:
  RaftCommo() = delete;
  explicit RaftCommo(PollMgr*);

  // Part 1A: elections + heartbeats
  void SendRequestVote(parid_t par_id,
                       siteid_t from_site_id,
                       siteid_t to_site_id,
                       uint64_t term);

  void SendEmptyAppendEntries(parid_t par_id,
                              siteid_t from_site_id,
                              siteid_t to_site_id,
                              uint64_t term);

  // Optional demo method (not used by tests)
  Future* SendString(parid_t par_id, siteid_t site_id, const string& msg, string* res);

  /* Do not modify this class below here */

  friend class FpgaRaftProxy;
 public:
#ifdef RAFT_TEST_CORO
  std::recursive_mutex rpc_mtx_ = {};
  uint64_t rpc_count_ = 0;
#endif
};

} // namespace janus
