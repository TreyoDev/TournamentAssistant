#pragma once

#include "TA/Models.hpp"

#include "libcurl/shared/curl.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <future>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <tuple>
#include <vector>

namespace TA {
    class Client {
    public:
        using UiCallback = std::function<void()>;

        static Client& instance();

        void setUiCallback(UiCallback callback);
        void connect();
        void disconnect();
        void joinTournament(std::string tournamentId);

        State state() const;
        std::string status() const;
        // the code to enter at beatkhana.com/otp while signing in, empty otherwise
        std::string pairingCode() const;
        std::string selectedTournamentId() const;
        std::string selfGuid() const;
        bool connected() const;
        bool connecting() const { return connecting_ || reconnecting_; }
        bool inTournament() const;
        std::optional<Match> currentMatch() const;
        std::optional<Map> selectedMatchMap() const;
        std::optional<Prompt> activePrompt() const;
        std::optional<GameplayParameters> activeSong() const;
        std::vector<LeaderboardEntry> leaderboard(std::string const& eventId, std::string const& mapId) const;
        int32_t remainingAttempts(std::string const& eventId, std::string const& mapId) const;
        int32_t scoreUpdateFrequency() const;
        bool replayStreamingEnabled() const;
        bool replayRecordingEnabled() const;

        void setLocalPlayState(PlayState playState);
        void setLocalDownloadState(DownloadState downloadState);
        void setLocalTeam(std::string teamId);
        void clearTransientGameplayState(std::string reason);
        std::optional<User> selfUser() const;

        void dismissPrompt();
        void sendPromptResponse(Prompt prompt, std::string value);
        void requestLeaderboard(std::string tournamentId, std::string eventId, std::string mapId);
        void requestRemainingAttempts(std::string tournamentId, std::string eventId, std::string mapId);
        void playQualifierMap(std::string tournamentId, std::string eventId, Map map);
        void practiceQualifierMap(Map map);
        void ensureMapDownloaded(Map map);

        void sendLoadSongResponse(std::string const& requester, std::string const& requestId, std::string const& levelId, bool success, std::string message);
        void sendPreloadImageResponse(std::string const& requester, std::string const& requestId, std::string const& fileId, bool success, std::string message);
        void sendRealtimeScore(RealtimeScore score);
        void sendReplayStream(std::vector<uint8_t> payload);
        // Sends a recorded replay in chunks on its own thread, each chunk waits for the server's answer
        void submitReplay(std::string tournamentId, std::string matchId, std::string fileName, std::vector<uint8_t> data);
        void sendSongFinished(GameplayParameters const& parameters, SongCompletionType type, int32_t score, int32_t misses, int32_t badCuts, int32_t goodCuts, float endTime, int32_t maxScore, double accuracy);

    private:
        Client() = default;
        ~Client();

        void workerConnect();
        bool pairWithBeatKhana();
        void setPairingCode(std::string code);
        // false if stop_ was set while waiting
        bool sleepUnlessStopped(std::chrono::milliseconds duration);
        void receiveLoop();
        void heartbeatLoop();
        void sendLoop();
        void handlePacket(Packet packet);
        void applyEvent(Event const& event);
        void notifyUi();
        void setStatus(std::string value);
        void failPendingResponses(std::string message);

        // Brings a lost connection back and joins the tournament again, so a player is not left out of the
        // match until they notice and press Reconnect
        void startReconnect(std::string tournamentId, std::string teamId);
        void reconnectWorker(uint64_t generation, std::string tournamentId, std::string teamId);
        // Sends a song result that was made while the connection was down, or just before it went down
        void flushPendingResult();
        void handleControl(Packet const& packet);
        void confirmWorker(uint64_t serial);

        std::future<Response> sendRequest(Request request);
        void sendPacket(Packet packet);
        void sendUserUpdate(User const& user);
        void submitQualifierScore(Map const& map, LeaderboardEntry score);
        Response submitQualifierScoreBlocking(Map const& map, LeaderboardEntry score);

        Tournament* findTournamentLocked(std::string const& tournamentId);
        User* findSelfLocked();
        static bool isSuccess(Response const& response);
        static std::string qualifierKey(std::string const& eventId, std::string const& mapId);

        mutable std::mutex mutex_;
        mutable std::mutex ioMutex_;
        // connect() and disconnect() join and replace the worker threads: one at a time (the UI and the
        // automatic reconnect can both call them)
        std::recursive_mutex lifecycleMutex_;
        std::mutex sendQueueMutex_;
        std::condition_variable sendQueueCondition_;
        std::deque<std::vector<uint8_t>> sendQueue_;
        UiCallback uiCallback_;
        State state_;
        std::string status_ = "Not connected";
        std::string pairingCode_;
        std::string selectedTournamentId_;
        std::string selfGuid_;
        std::optional<Prompt> activePrompt_;
        std::optional<GameplayParameters> activeSong_;
        std::optional<std::tuple<std::string, std::string, std::string, Map>> activeQualifier_;
        std::map<std::string, std::vector<LeaderboardEntry>> leaderboards_;
        std::map<std::string, int32_t> remainingAttempts_;
        std::map<std::string, bool> downloadRequests_;
        std::map<std::string, DownloadState> downloadStatesByLevel_;
        std::map<std::string, std::promise<Response>> pendingResponses_;

        // Who we were and where when the coordinator started the song. The result and the live scores go out
        // under these: after a reconnect mid-song we have a new id the coordinator has never seen
        std::optional<User> songPlayer_;
        std::string songTournamentId_;
        std::string songMatchId_;
        // The last song result, kept until it is sure to have arrived
        std::optional<Packet> pendingResult_;
        bool pendingResultSent_ = false;
        std::chrono::steady_clock::time_point pendingResultAt_{};

        // A coordinator that knows this build (see handleControl) confirms results: in the tournament it said
        // so in, a result is sent again until it is confirmed
        std::string confirmingTournamentId_;
        uint64_t resultSerial_ = 0;
        // The map the coordinator last had us load
        std::string loadedLevelId_;
        // The latest load and play a coordinator asked for: an older one that ends later says nothing about now
        uint64_t loadSerial_ = 0;
        uint64_t playSerial_ = 0;

        int socketFd_ = -1;
        CURL* curl_ = nullptr;
        std::atomic<bool> connected_{false};
        std::atomic<bool> connecting_{false};
        std::atomic<bool> stop_{false};
        std::atomic<bool> reconnecting_{false};
        std::atomic<bool> signInRejected_{false};
        // changes whenever the user (or the UI) disconnects on purpose: a reconnect in progress then gives up
        std::atomic<uint64_t> generation_{0};
        std::thread connectThread_;
        std::thread receiveThread_;
        std::thread heartbeatThread_;
        std::thread sendThread_;
    };
}
