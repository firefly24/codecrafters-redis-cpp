#include "async/pending_request.hpp"
#include <chrono>
#include <memory>
#include "async/deadline_scheduler.hpp"
#include "client_connection.hpp"

void DeadlineScheduler::addDeadline(const std::shared_ptr<PendingRequest>& request)
{
    //if(auto request = pending_request.lock())
    {
        if( (request->state_ != RequestState::Pending) || (!request->deadline.has_value()) )
            return; 

        Waiter new_entry;
        new_entry.deadline = request->deadline.value();
        new_entry.request = request;

        earliest_deadline_.push(new_entry);
    }
}

std::shared_ptr<PendingRequest> DeadlineScheduler::getEarliestDeadline()
{
    while( (!earliest_deadline_.empty()) )
    {
        auto request = earliest_deadline_.top().request.lock();

        if(request && (request->state_ == RequestState::Pending) )
                return request;

        earliest_deadline_.pop();
    }
    return nullptr;
}

bool DeadlineScheduler::isTimedOut(const Deadline& deadline)
{
    return (deadline <= std::chrono::steady_clock::now());
}

int DeadlineScheduler::getCountdownDurationMs(const Deadline& deadline)
{
    if(isTimedOut(deadline))
        return 0;

    auto countdown_ms = deadline - std::chrono::steady_clock::now();

    // return milliseconds countdown to timeout
    return static_cast<int>(std::chrono::ceil<std::chrono::milliseconds>(countdown_ms).count());
}

int DeadlineScheduler::getNextTimeoutMs()
{
    auto earliest_request = getEarliestDeadline();
    if(earliest_request)
        return getCountdownDurationMs(earliest_request->deadline.value());

    return -1;
}