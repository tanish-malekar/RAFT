#pragma once

#include <atomic>
#include <chrono>
#include <random>
#include <thread>
#include <vector>

#include "../__dep__.h"
#include "../constants.h"
#include "../scheduler.h"
#include "../classic/tpc_command.h"
#include "commo.h"

namespace janus {

// Heartbeat pacing must be <= 10/s per tester.
#define HEARTBEAT_INTERVAL_US 100000  // 100 ms
// Larger than 150–300ms due to tester’s RPC cap; still elect <5s.
#define ELECTION_TIMEOUT_MIN_US 700000   // 0.7 s
#define ELECTION_TIMEOUT_MAX_US 1200000  // 1.2 s

class RaftServer : public TxLogServer {
 public:
  enum Role { Follower, Candidate, Leader };

  explicit RaftServer(Frame* frame);

  // Required by tests
  bool Start(std::shared_ptr<Marshallable>& cmd, uint64_t* index, uint64_t* term);
  void GetState(bool* is_leader, uint64_t* term);
  bool RequestVote();  // not used directly; kept for symmetry
  void OnRequestVoteReply(uint64_t responder_term, bool granted, siteid_t responder_id);


  // Network control hooks used by tests
  void Disconnect();   // disconnect this server
  void Reconnect();    // reconnect this server
  bool IsDisconnected();

  // RPC entrypoints (called by RaftServiceImpl)
  void OnRequestVote(uint64_t candidate_term, uint64_t candidate_id,
                     /*out*/ uint64_t* current_term,
                     /*out*/ bool_t* vote_granted);

  void OnEmptyAppendEntries(uint64_t leader_term, uint64_t leader_id,
                            /*out*/ uint64_t* current_term,
                            /*out*/ bool_t* ok);

 protected:
  // Lifecycle hooks (Setup is always in the same OS thread as RPC handlers)
  void Setup();
  void BgLoop();  // election/heartbeat background loop

  // Helpers
  void BecomeFollower(uint64_t new_term, int64_t leader_id = -1);
  void BecomeCandidate();
  void BecomeLeader();
  void ResetElectionTimer();
  std::chrono::microseconds RandomElectionTimeout();

  // State (guarded by mtx_)
  Role     role_         = Follower;
  uint64_t current_term_ = 0;
  int64_t  voted_for_    = -1;
  int64_t  leader_id_    = -1;

  int votes_granted_ = 0;
  int cluster_size_  = 1; // self + known remotes; never decreases during runtime
  std::unordered_set<siteid_t> votes_from_; // responders counted this term


  // Timers
  std::chrono::steady_clock::time_point last_heard_          = std::chrono::steady_clock::now();
  std::chrono::microseconds             election_timeout_     = std::chrono::microseconds(ELECTION_TIMEOUT_MIN_US);
  std::chrono::steady_clock::time_point last_heartbeat_sent_  = std::chrono::steady_clock::now();

  // Cluster topology (peer site ids)
  std::vector<siteid_t> peers_;

  // Control
  std::atomic<bool> stop_{false};
  bool disconnected_ = false;

  // Utility used by tests to toggle network (flag only here)
  void DisconnectInternal(bool disconnect);
};

}  // namespace janus
