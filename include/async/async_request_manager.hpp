#pragma once

#include "pending_request.hpp"
#include "deadline_scheduler.hpp"
#include <memory>
#include <optional>
#include <unordered_map>
#include <string>
#include <vector>
#include "key_types.hpp"

class ClientConnection;

class AsyncRequestManager
{

private:
    std::unordered_map<std::string, std::vector<std::weak_ptr<PendingRequest>>> waiters_;

    RequestId last_request_id_{0};

    RequestId getNextRequestId();

    DeadlineScheduler deadline_tracker_;

    std::optional<std::pair<std::string,KeyType>> notified_key_;

public:

   void registerNewRequest( std::shared_ptr<ClientConnection> client,
                        const std::string& key,
                        const std::string& cmd,
                        const std::vector<std::string>& cmd_args,
                        std::optional<Deadline> deadline);

    void notifyResourceAvailable(const std::string& key,const KeyType& key_type);

    bool hasUnblockableClients();

    std::shared_ptr<PendingRequest> getNextRequest(std::size_t& idx);

    void cancelRequest(const std::shared_ptr<PendingRequest>& request);

    void completeRequest(const std::shared_ptr<PendingRequest>& request);

    bool expireRequest(const std::shared_ptr<PendingRequest>& request);

    const KeyType getBlockingKeyType() const;

    void clearResourceNotification();

    std::vector<std::shared_ptr<PendingRequest>> expireOverdueRequests();

    static std::optional<Deadline> parseDeadline(const std::string& deadline_raw);
    static std::optional<Deadline> parseDeadlineMs(const std::string& deadline_raw);

    int earliestClientTimoutMs();
};
