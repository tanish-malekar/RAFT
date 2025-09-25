#include "server.h"
// #include "paxos_worker.h"
#include "exec.h"
#include "frame.h"
#include "coordinator.h"
#include "../classic/tpc_command.h"
#include "raft_rpc.h"
#include "macros.h"

namespace janus
{

  RaftServer::RaftServer(Frame *frame)
  {
    frame_ = frame;
    /* Your code here for server initialization. Note that this function is
       called in a different OS thread. Be careful about thread safety if
       you want to initialize variables here. */
  }

  void RaftServer::Setup()
  {
    /* Your code here for server setup. Due to the asynchronous nature of the
       framework, this function could be called after a RPC handler is triggered.
       Your code should be aware of that. This function is always called in the
       same OS thread as the RPC handlers. */

    // Build peer list from communicator proxies (site ids)
    peers_.clear();
    for (auto &p : commo()->rpc_par_proxies_[partition_id_])
    {
      peers_.push_back(p.first);
    }
    cluster_size_ = 1 + static_cast<int>(peers_.size()); // freeze here
    ResetElectionTimer();
    std::thread([this]()
                { this->BgLoop(); })
        .detach();
  }

  void RaftServer::BgLoop()
  {
    using namespace std::chrono;
    while (!stop_.load())
    {
      {
        std::unique_lock<std::recursive_mutex> lk(mtx_);
        auto now = steady_clock::now();

        // Build a fresh recipient list from currently visible peers (for sends only).
        std::vector<siteid_t> recipients;
        recipients.reserve(commo()->rpc_par_proxies_[partition_id_].size());
        for (auto &pr : commo()->rpc_par_proxies_[partition_id_])
        {
          siteid_t sid = pr.first;
          if (sid != loc_id_)
            recipients.push_back(sid);
        }

        if (role_ == Leader)
        {
          // Send heartbeats at most every HEARTBEAT_INTERVAL_US
          if (duration_cast<microseconds>(now - last_heartbeat_sent_).count() >=
              HEARTBEAT_INTERVAL_US)
          {
            for (auto peer : recipients)
            {
              if (peer == loc_id_)
                continue;
              if (disconnected_)
                continue;
              static_cast<RaftCommo *>(commo())->SendEmptyAppendEntries(
                  partition_id_, loc_id_, peer, current_term_);
            }
            last_heartbeat_sent_ = now;
          }
        }
        else
        {
          // Election timeout?
          if (duration_cast<microseconds>(now - last_heard_) >= election_timeout_)
          {
            BecomeCandidate();

            for (auto peer : recipients)
            {
              if (peer == loc_id_)
                continue;
              if (disconnected_)
                continue;
              static_cast<RaftCommo *>(commo())->SendRequestVote(
                  partition_id_, loc_id_, peer, current_term_);
            }

            // Always backoff to avoid busy spinning in case of split vote
            ResetElectionTimer();
          }
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
  }

  void RaftServer::ResetElectionTimer()
  {
    using namespace std::chrono;
    last_heard_ = steady_clock::now();
    election_timeout_ = RandomElectionTimeout();
  }

  std::chrono::microseconds RaftServer::RandomElectionTimeout()
  {
    static thread_local std::mt19937_64 rng{std::random_device{}()};
    std::uniform_int_distribution<long long> dist(ELECTION_TIMEOUT_MIN_US, ELECTION_TIMEOUT_MAX_US);
    return std::chrono::microseconds(dist(rng));
  }

  void RaftServer::BecomeFollower(uint64_t new_term, int64_t leader_id)
  {
    role_ = Follower;
    if (new_term > current_term_)
    {
      current_term_ = new_term;
      voted_for_ = -1;
    }
    if (leader_id >= 0)
      leader_id_ = leader_id;
    ResetElectionTimer();
  }

  void RaftServer::BecomeCandidate()
  {
    role_ = Candidate;
    current_term_ += 1;
    voted_for_ = loc_id_;
    leader_id_ = -1;
    votes_granted_ = 1; // self-vote
    votes_from_.clear();
    votes_from_.insert(loc_id_);
    ResetElectionTimer();
  }

  void RaftServer::BecomeLeader()
  {
    using namespace std::chrono;
    role_ = Leader;
    leader_id_ = loc_id_;
    // Force immediate heartbeat
    last_heartbeat_sent_ = steady_clock::now() - microseconds(HEARTBEAT_INTERVAL_US);
  }

  bool RaftServer::Start(std::shared_ptr<Marshallable> & /*cmd*/, uint64_t *index, uint64_t *term)
  {
    std::lock_guard<std::recursive_mutex> lk(mtx_);
    if (role_ != Leader)
      return false;
    // Part 1A: no log replication yet; return synthetic index for now.
    *term = current_term_;
    static uint64_t fake_idx = 0;
    *index = ++fake_idx;
    return true;
  }

  void RaftServer::GetState(bool *is_leader, uint64_t *term)
  {
    std::lock_guard<std::recursive_mutex> lk(mtx_);
    *is_leader = (role_ == Leader);
    *term = current_term_;
  }

  bool RaftServer::RequestVote() { return false; }

  void RaftServer::OnRequestVoteReply(uint64_t responder_term, bool granted, siteid_t responder_id)
  {
    std::lock_guard<std::recursive_mutex> lk(mtx_);
    if (responder_term > current_term_)
    {
      BecomeFollower(responder_term);
      return;
    }
    if (role_ != Candidate)
      return;
    if (!granted)
      return;
    if (responder_term != current_term_)
      return;
    if (votes_from_.count(responder_id))
      return;

    votes_from_.insert(responder_id);
    votes_granted_++;

    // Majority computed from fixed cluster size, but never less than 3
    int majority = cluster_size_ / 2 + 1;
    int floor_majority = std::max(3, majority); // <<< add this line
    if (votes_granted_ >= floor_majority)
    {
      BecomeLeader();
    }
  }

  void RaftServer::OnRequestVote(uint64_t candidate_term, uint64_t candidate_id,
                                 uint64_t *current_term_out, bool_t *vote_granted)
  {
    std::lock_guard<std::recursive_mutex> lk(mtx_);
    *vote_granted = false;

    if (candidate_term < current_term_)
    {
      *current_term_out = current_term_;
      return;
    }
    if (candidate_term > current_term_)
    {
      BecomeFollower(candidate_term);
    }
    // Vote if not voted this term, or already voted for the same candidate
    if (voted_for_ == -1 || voted_for_ == (int64_t)candidate_id)
    {
      voted_for_ = candidate_id;
      *vote_granted = true;
      ResetElectionTimer();
    }
    *current_term_out = current_term_;
  }

  void RaftServer::OnEmptyAppendEntries(uint64_t leader_term, uint64_t leader_id,
                                        uint64_t *current_term_out, bool_t *ok)
  {
    std::lock_guard<std::recursive_mutex> lk(mtx_);
    *ok = false;

    if (leader_term < current_term_)
    {
      *current_term_out = current_term_;
      return;
    }
    if (leader_term >= current_term_)
    {
      BecomeFollower(leader_term, (int64_t)leader_id);
      *ok = true;
    }
    *current_term_out = current_term_;
  }

  // Tester calls these to simulate network toggles. We only set a flag here;
  // the test harness also manipulates network speed elsewhere.
  void RaftServer::DisconnectInternal(bool disconnect)
  {
    std::lock_guard<std::recursive_mutex> lk(mtx_);
    disconnected_ = disconnect;
  }

  void RaftServer::Disconnect() { DisconnectInternal(true); }
  void RaftServer::Reconnect() { DisconnectInternal(false); }

  bool RaftServer::IsDisconnected() { return disconnected_; }

} // namespace janus
