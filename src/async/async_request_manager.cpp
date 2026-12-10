#include "async/async_request_manager.hpp"
#include "async/pending_request.hpp"
#include "client_connection.hpp"
#include "key_types.hpp"

#include <memory>
#include <optional>
#include <vector>


RequestId AsyncRequestManager::getNextRequestId()
{
    return ++last_request_id_;
}

void AsyncRequestManager::createRequest( const std::string& key,
                        const std::string& cmd,
                        const std::vector<std::string>& cmd_args,
                        std::optional<Deadline> deadline)
{
    std::shared_ptr<PendingRequest> request = std::make_shared<PendingRequest>();

    request->id = getNextRequestId();

    request->state_ = RequestState::Pending;
    request->deadline = deadline;

    request->cmd = cmd;
    request->key = key;

    request->cmd_args = cmd_args;

    staged_request_ = request;
}

bool AsyncRequestManager::registerPendingRequest(std::shared_ptr<ClientConnection> client)
{
    if(!staged_request_ || !client || (client->isBlocked()) || (staged_request_->key.empty())
        || staged_request_->state_ != RequestState::Pending )
    {
        staged_request_.reset();
        return false;
    }

    waiters_[staged_request_->key].push_back(staged_request_);

    staged_request_->client = client;

    //client->setPendingRequest(staged_request_);
    client->block(staged_request_);

    //  added in deadline tracker
    deadline_tracker_.addDeadline(staged_request_);

    staged_request_.reset();
    return true;
}

bool AsyncRequestManager::requestPending()
{
    return (staged_request_ != nullptr);
}

void AsyncRequestManager::notifyResourceAvailable(const std::string &key, const KeyType& key_type)
{
    auto it = waiters_.find(key);

    if(it == waiters_.end() || it->second.empty())
    {
        notified_key_.reset();
    }
    else
    {
        notified_key_ = {key,key_type};
    }
}

bool AsyncRequestManager::hasUnblockableClients()
{
    return notified_key_.has_value();
}

std::shared_ptr<PendingRequest> AsyncRequestManager::getNextRequest(std::size_t& idx)
{
    // TODO: how to optimize this to avoid key map lookup for every fetch 

    if(!notified_key_.has_value()) 
        return nullptr;

    auto it = waiters_.find(notified_key_.value().first);

    if(it == waiters_.end() || it->second.empty())
    {
        notified_key_.reset();
        return nullptr;
    }

    auto& requests = it->second;

    while(idx < requests.size() )
    {
        auto request = requests[idx].lock();

        if(request && request->state_ == RequestState::Pending)
        {
            idx++;
            return request;
        }
        else {
            requests.erase(requests.begin() + idx);
        }
    }
    notified_key_.reset();
    return nullptr;
}

// When client disconnects, cleanup request
void AsyncRequestManager::cancelRequest(const std::shared_ptr<PendingRequest>& request)
{
    request->state_ = RequestState::Cancelled;

    if(auto client = request->client.lock())
    {
    //    client->removePendingRequest();
        client->unblock(request);
    }
}

void AsyncRequestManager::completeRequest(const std::shared_ptr<PendingRequest>& request)
{
    if(!request || (request->state_ != RequestState::Pending))
        return;

    request->state_ = RequestState::Completed;
    if(auto client = request->client.lock())
    {
    //    client->removePendingRequest();
        client->unblock(request);
    }

}

bool AsyncRequestManager::expireRequest(const std::shared_ptr<PendingRequest>& request)
{
    if(!request || (request->state_ != RequestState::Pending))
        return false;

    request->state_ = RequestState::TimedOut;

    if(auto client = request->client.lock())
    {
    //    client->removePendingRequest();
        client->unblock(request);
    }

    return true;
}

std::vector<std::shared_ptr<PendingRequest>> AsyncRequestManager::expireOverdueRequests()
{
    std::vector<std::shared_ptr<PendingRequest>> overdue_requests;

    while(auto request = deadline_tracker_.getEarliestDeadline())
    {
        //if(deadline_tracker_.getCountdownDurationMs(request->deadline.value()) > 0)
        if(!deadline_tracker_.isTimedOut(request->deadline.value()))
            break;
            
        if(expireRequest(request))
            overdue_requests.push_back(request);
    }
    return overdue_requests;
}

void AsyncRequestManager::clearResourceNotification()
{
    notified_key_.reset();
}

const KeyType AsyncRequestManager::getBlockingKeyType() const
{
    if(!notified_key_.has_value())
        return KeyType::NONE;

    return notified_key_.value().second;
}

int AsyncRequestManager::earliestClientTimoutMs()
{
    return deadline_tracker_.getNextTimeoutMs();
}