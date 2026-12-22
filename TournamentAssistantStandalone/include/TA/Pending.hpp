#pragma once

#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

// Two small pieces of bookkeeping with no game code in them, so that they can be run off a headset
namespace TA {
    // One piece of work per key: whoever asks for it while it is under way waits for the same answer
    template <typename Callback>
    class Shared {
    public:
        // True: nobody is on it, the caller does the work and calls take() when it is done
        bool join(std::string const& key, Callback callback) {
            std::scoped_lock lock(mutex_);
            auto [entry, first] = waiting_.try_emplace(key);
            if (callback) entry->second.push_back(std::move(callback));
            return first;
        }

        std::vector<Callback> take(std::string const& key) {
            std::scoped_lock lock(mutex_);
            auto entry = waiting_.find(key);
            if (entry == waiting_.end()) return {};
            auto callbacks = std::move(entry->second);
            waiting_.erase(entry);
            return callbacks;
        }

    private:
        std::mutex mutex_;
        std::map<std::string, std::vector<Callback>> waiting_;
    };

    // A synced start holds the song until the coordinator lets it go. That word can come before this game is far
    // enough to hold anything (still loading): it is remembered, and the song is then not held at all
    class SyncGate {
    public:
        // A new song was asked for, or the last one was called off: an older release means nothing to it
        void reset() {
            std::scoped_lock lock(mutex_);
            holding_ = released_ = false;
        }

        // The song is about to start. False: it was let go already, do not hold it
        bool hold() {
            std::scoped_lock lock(mutex_);
            holding_ = !std::exchange(released_, false);
            return holding_;
        }

        // True: a song was being held (or was about to be) and can go on
        bool release() {
            std::scoped_lock lock(mutex_);
            if (std::exchange(holding_, false)) return true;
            released_ = true;
            return false;
        }

    private:
        std::mutex mutex_;
        bool holding_ = false;
        bool released_ = false;
    };
}
