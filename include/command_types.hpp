#pragma once

#include <string>
#include <unordered_map>
#include <vector>

using CommandString = std::vector<std::string>;

enum class Command
{
    PING,
    ECHO,
    GET,
    SET,
    RPUSH,
    LPUSH,
    LRANGE,
    LLEN,
    LPOP,
    BLPOP,
    TYPE,
    XADD,
    XRANGE,
    XREAD,
    INCR,
    MULTI,
    EXEC,
    DISCARD,
    WATCH,
    UNWATCH,
    INFO,
    REPLCONF,
    PSYNC,
    UNKNOWN
};

enum class CommandType
{
    DATA_READS,
    DATA_MODIFY,
    CONTROL,
    TRANSACTION,
    CONFIG,
    UNKNOWN
};

inline Command toCommand(const std::string& cmd_name)
{
    static const std::unordered_map<std::string, Command> commands = 
        {
            {"PING", Command::PING},
            {"ECHO", Command::ECHO},
            {"GET", Command::GET},
            {"SET", Command::SET},
            {"RPUSH", Command::RPUSH},
            {"LPUSH", Command::LPUSH},
            {"LRANGE", Command::LRANGE},
            {"LLEN", Command::LLEN},
            {"LPOP", Command::LPOP},
            {"BLPOP", Command::BLPOP},
            {"TYPE", Command::TYPE},
            {"XADD", Command::XADD},
            {"XRANGE", Command::XRANGE},
            {"XREAD", Command::XREAD},
            {"INCR", Command::INCR},
            {"MULTI", Command::MULTI},
            {"EXEC", Command::EXEC},
            {"DISCARD",Command::DISCARD},
            {"WATCH", Command::WATCH},
            {"UNWATCH", Command::UNWATCH},
            {"REPLCONF", Command::REPLCONF},
            {"PSYNC", Command::PSYNC},
            {"INFO", Command::INFO}
        };
    auto it = commands.find(cmd_name);

    return (it != commands.end())? it->second: Command::UNKNOWN;
}

inline CommandType toCommandType(const Command& command)
{
    static const std::unordered_map<Command,CommandType> cmd_type_ = 
        {
            {Command::PING, CommandType::DATA_READS},
            {Command::ECHO, CommandType::DATA_READS},
            {Command::GET,CommandType::DATA_READS},
            {Command::SET, CommandType::DATA_MODIFY},
            {Command::INCR, CommandType::DATA_MODIFY},
            {Command::RPUSH, CommandType::DATA_MODIFY},
            {Command::LPUSH,CommandType::DATA_MODIFY},
            {Command::LRANGE, CommandType::DATA_READS},
            {Command::LLEN, CommandType::DATA_READS},
            {Command::LPOP, CommandType::DATA_MODIFY},
            {Command::BLPOP, CommandType::DATA_MODIFY},
            {Command::TYPE, CommandType::DATA_READS},
            {Command::XADD, CommandType::DATA_MODIFY},
            {Command::XRANGE, CommandType::DATA_READS},
            {Command::XREAD, CommandType::DATA_READS},
            {Command::MULTI, CommandType::CONTROL},
            {Command::EXEC, CommandType::CONTROL},
            {Command::DISCARD, CommandType::CONTROL},
            {Command::WATCH, CommandType::CONTROL},
            {Command::UNWATCH, CommandType::CONTROL},
            {Command::INFO, CommandType::CONFIG},
            {Command::REPLCONF, CommandType::CONFIG},
            {Command::PSYNC, CommandType::CONFIG}
        };
    auto it = cmd_type_.find(command);

    return (it != cmd_type_.end())? it->second: CommandType::UNKNOWN;
}

inline static bool isControlCommandType(const Command& command)
{
    return (toCommandType(command) == CommandType::CONTROL);
}

inline static bool isDataWriteCommandType(const Command& command)
{
    return (toCommandType(command) == CommandType::DATA_MODIFY);
}