#pragma once

#include <cstdint>
#include <functional>
#include <string>
#include <vector>

namespace TA::StreamSync {
    // A song was asked for: a release from before now is not for it
    void expect();
    // Holds the song that is starting until finish(). onStarted (main thread) is called once it is held, or is
    // playing because finish() came first
    void begin(std::function<void()> onStarted = nullptr);
    // pauses like streamsync, shows a countdown, and resumes at 0
    void beginCountdown(int32_t countdownMs);
    void finish();
    void clear();
    void clearImmediate();
    void showColor(std::string color);
    void setImage(std::vector<uint8_t> bytes);
    void showImage(bool show);
}
