#pragma once

#include "message_types.hpp"

class CommandHandler
{


    CommandResult handleSetKey(const std::vector<std::string>& cmd);
    CommandResult handleGetKey(const std::string& keyname);
    CommandResult handleGetType(const std::string& keyname);
    CommandResult handleListLength(const std::string& listname);
    CommandResult handleLeftRange(const std::string& listname,int start, int stop);
    CommandResult handleListPop(const std::string& listname, bool is_blocking, int array_count =0);
    CommandResult handleListPush(bool front,const std::vector<std::string>& cmd);

    CommandResult handleStreamAdd(const std::vector<std::string>& cmd);
    CommandResult handleStreamRange(const std::vector<std::string>& cmd);

};
