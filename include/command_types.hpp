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
    UNKNOWN
};

enum class CommandType
{
    DATA,
    CONTROL,
    TRANSACTION,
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
            {"WATCH", Command::WATCH}
        };
    auto it = commands.find(cmd_name);

    return (it != commands.end())? it->second: Command::UNKNOWN;
}

inline CommandType toCommandType(const Command& command)
{
    static const std::unordered_map<Command,CommandType> cmd_type_ = 
        {
            {Command::PING, CommandType::DATA},
            {Command::ECHO, CommandType::DATA},
            {Command::GET,CommandType::DATA},
            {Command::SET, CommandType::DATA},
            {Command::RPUSH, CommandType::DATA},
            {Command::LPUSH,CommandType::DATA},
            {Command::LRANGE, CommandType::DATA},
            {Command::LLEN, CommandType::DATA},
            {Command::LPOP, CommandType::DATA},
            {Command::BLPOP, CommandType::DATA},
            {Command::TYPE, CommandType::DATA},
            {Command::XADD, CommandType::DATA},
            {Command::XRANGE, CommandType::DATA},
            {Command::XREAD, CommandType::DATA},
            {Command::INCR, CommandType::DATA},
            {Command::MULTI, CommandType::TRANSACTION},
            {Command::EXEC, CommandType::TRANSACTION},
            {Command::DISCARD, CommandType::TRANSACTION},
            {Command::WATCH, CommandType::TRANSACTION}
        };
    auto it = cmd_type_.find(command);

    return (it != cmd_type_.end())? it->second: CommandType::UNKNOWN;
}

inline static bool isControlCommandType(const Command& command)
{
    return (toCommandType(command) == CommandType::TRANSACTION);
}