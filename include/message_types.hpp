#pragma once 
#include <string>
#include <utility>
#include <vector>

enum class MsgType
{
    SIMPLE,
    BULK,
    EMPTY,
    NULL_ARRAY,
    INTEGER,
    ARRAY,
    ERROR,
    DEFER,
    RAW,
    NO_RESPONSE,
    INVALID 
};

struct CommandResult
{
    MsgType type;
    std::string result;
    std::vector<std::string> result_array;

    CommandResult(): type(MsgType::INVALID),result("")
    {}
    CommandResult(MsgType msg_type): type(msg_type), result("")
    {}
    CommandResult(MsgType msg_type, std::string result_str): type(msg_type), result(result_str)
    {}

    bool isDeferred() const{
        return type == MsgType::DEFER;
    }

    bool needNoResponse() const{
        return type == MsgType::NO_RESPONSE;
    }
};

const static CommandResult NULL_RESPONSE(MsgType::NULL_ARRAY);

static CommandResult simpleResponseMsg(const std::string& response)
{
    return CommandResult(MsgType::SIMPLE, response);
}

static CommandResult errorResponseMsg(const std::string& error_msg)
{
    return CommandResult(MsgType::ERROR, error_msg);
}

static CommandResult invalidResponseMsg()
{
    return CommandResult(MsgType::INVALID);
}

static CommandResult integerTypeResponseMsg(const std::string& numeric_str)
{
    return CommandResult(MsgType::INTEGER,numeric_str);
}

static CommandResult rawResponseMsg(const std::string& response)
{
    return CommandResult(MsgType::RAW, response);
}

static CommandResult emptyResponse()
{
    return CommandResult(MsgType::EMPTY);
}

static CommandResult deferResponse()
{
    return CommandResult(MsgType::DEFER);
}

static CommandResult bulkResponse(const std::string& response)
{
    return CommandResult(MsgType::BULK, std::move(response));
}

static CommandResult nullResponse()
{
    return CommandResult(MsgType::NULL_ARRAY);
}

static CommandResult noResponse()
{
    return CommandResult(MsgType::NO_RESPONSE);
}