#pragma once

#include <memory>
#include <chrono>
#include <string>
#include <vector>
#include <cstdint>
#include <optional>

class ClientConnection;

using ClientRef = std::weak_ptr<ClientConnection>;
using RequestId = std::uint64_t;
using Deadline = std::chrono::steady_clock::time_point;

enum class RequestState
{
    Pending,    // Waiting for resource
    Completed,   // Resource available
    TimedOut,   // Deadline passed
    Cancelled   // Client disconnected
};

struct PendingRequest
{
    // identity
    RequestId id;
    ClientRef client;

    // state
    RequestState state_;
    std::optional<Deadline> deadline;

    // Operation related
    std::string key;
    std::string cmd;
    std::vector<std::string> cmd_args;
};