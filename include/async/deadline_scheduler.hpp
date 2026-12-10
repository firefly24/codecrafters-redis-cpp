#pragma once

#include <chrono>
#include <memory>
#include <queue>
#include <vector>

//#include "async/pending_request.hpp"
class PendingRequest;
using Deadline = std::chrono::steady_clock::time_point;

class DeadlineScheduler
{
private:
    struct Waiter
    {
        Deadline deadline;
        std::weak_ptr<PendingRequest> request;
    };

    struct LargerDeadline{
        bool operator()(const Waiter& a, const Waiter& b) {
            return a.deadline > b.deadline;
        }
    };

    std::priority_queue<Waiter, std::vector<Waiter>, LargerDeadline> earliest_deadline_;

public:
    void addDeadline(const std::shared_ptr<PendingRequest>& request);
    std::shared_ptr<PendingRequest> getEarliestDeadline();

    static int getCountdownDurationMs(const Deadline& deadline);

    int getNextTimeoutMs();

    //bool isTimedOut

    //bool expireRequest(std::shared_ptr<PendingRequest>& request);

};