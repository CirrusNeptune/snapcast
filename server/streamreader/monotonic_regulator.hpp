#pragma once

#include <cstdint>
#include <cstring>
#include "common/sample_format.hpp"
#include "common/snap_exception.hpp"
#include "common/time_defs.hpp"
#include "common/aixlog.hpp"
#include "common/double_buffer.hpp"

namespace streamreader
{

class MonotonicRegulator
{
    static constexpr auto LOG_TAG = "MonotonicRegulator";
    static constexpr auto kCorrectionBegin = chronos::usec(100);

public:
    MonotonicRegulator(uint32_t chunkMs, const SampleFormat& sampleFormat)
        : frameSize_(sampleFormat.frameSize())
        , rate_(sampleFormat.rate())
        , chunkFrames_(chunkMs * rate_ / 1000)
        , readFrames_(chunkFrames_)
    {
        shortBuffer_.setSize(100);
        miniBuffer_.setSize(20);
    }

    uint32_t getReadSize() const { return readFrames_ * frameSize_; }
    uint32_t getChunkSize() const { return chunkFrames_ * frameSize_; }

    void regulateFrames(uint8_t* dataIn, uint32_t sizeIn, uint8_t* dataOut, uint32_t sizeOut)
    {
        if (sizeIn != getReadSize())
            throw SnapException("Monotonic regulator fed incorrect size: " + std::to_string(sizeIn) + " bytes, expected: " + std::to_string(getReadSize()) + " bytes");
        if (sizeOut != getChunkSize())
            throw SnapException("Monotonic regulator outputting incorrect size: " + std::to_string(sizeOut) + " bytes, expected: " + std::to_string(getChunkSize()) + " bytes");

        if (frameDelta_ <= -chunkFrames_)
        {
            memset(dataOut, 0, sizeOut);
            frameDelta_ += chunkFrames_;
            return;
        }
        if (frameDelta_ >= chunkFrames_)
        {
            memset(dataOut, 0, sizeOut);
            frameDelta_ -= chunkFrames_;
            return;
        }

        int64_t framesCorrection = std::clamp<int64_t>(frameDelta_, -chunkFrames_ + 1, readFrames_ - 1);
        frameDelta_ -= framesCorrection;

        const auto max = framesCorrection < 0 ? chunkFrames_ : readFrames_;
        // Divide the buffer into one more slice than frames that need to be dropped.
        // We will drop/repeat 0 frames from the first slice, 1 frame from the second, ..., and framesCorrection frames from the last slice.
        size_t slices = std::abs(framesCorrection) + 1;
        // Size of each slice. The last slice may be bigger.
        auto size = max / slices;

        // LOG(TRACE, LOG_TAG) << "getNextPlayerChunk, frames: " << frames << ", correction: " << framesCorrection << " (" << toRead << "), slices: " << slices
        // << "\n";

        size_t pos = 0;
        for (size_t n = 0; n < slices; ++n)
        {
            // Adjust size in the last iteration, because the last slice may be bigger
            if (n + 1 == slices)
                size = max - pos;

            if (framesCorrection < 0)
            {
                // Read one frame less per slice from the input, but write a duplicated frame per slice to the output
                // LOG(TRACE, LOG_TAG) << "duplicate - requested: " << frames << ", read: " << toRead << ", slice: " << n << ", size: " << size << ", out pos: " <<
                // pos << ", source pos: " << pos - n << "\n";
                memcpy(dataOut + pos * frameSize_, dataIn + (pos - n) * frameSize_, size * frameSize_);
            }
            //    --      --
            //   -  -    -  -
            //  -    -  -    -
            // -      --      -

            //    --       --
            //   -  -     -  -
            //  -    --  -    -
            // -       --      -

            //    --       --
            //   -  -     -  -
            //  -    -_  -    -
            // -       --      -

            else
            {
                // Read all input frames, but skip a frame per slice when writing to the output.
                // LOG(TRACE, LOG_TAG) << "remove - requested: " << frames << ", read: " << toRead << ", slice: " << n << ", size: " << size << ", out pos: " << pos
                // - n << ", source pos: " << pos << "\n";
                memcpy(dataOut + (pos - n) * frameSize_, dataIn + pos * frameSize_, size * frameSize_);
            }
            pos += size;
        }
    }

    void reset()
    {
        startTime_ = {};
        readFramesCounter_ = 0;
        readFrames_ = chunkFrames_;
        frameDelta_ = 0;
        corr_ = 1.0;
        resetBuffers();
    }

    void init(std::chrono::time_point<std::chrono::steady_clock> startTime)
    {
        startTime_ = startTime;
        readFramesCounter_ = 0;
        readFrames_ = chunkFrames_;
        frameDelta_ = 0;
        corr_ = 1.0;
        resetBuffers();
    }

    void updateFrameDelta(uint64_t justReadFrames, std::chrono::time_point<std::chrono::steady_clock> timeNow = std::chrono::steady_clock::now())
    {
        if (startTime_.time_since_epoch() == std::chrono::steady_clock::duration::zero())
        {
            return;
        }

        const uint64_t framesToRead = corr_ < 1.0
            ? std::floor(justReadFrames * corr_)
            : std::ceil(justReadFrames * corr_);
        frameDelta_ += framesToRead - justReadFrames;
        readFramesCounter_ += framesToRead;
        const chronos::usec sampleDur(readFramesCounter_ * 1000000 / rate_);
        const chronos::usec monotonicDur = std::chrono::duration_cast<chronos::usec>(timeNow - startTime_);
        const chronos::usec age = monotonicDur - sampleDur;
        lastAge_ = age;

        readFrames_ = std::clamp(chunkFrames_ - frameDelta_, chunkFrames_ / static_cast<int64_t>(2), chunkFrames_ * static_cast<int64_t>(2));

        corr_ = 1.0;
        if (shortBuffer_.full())
        {
            const chronos::usec::rep shortMedian = shortBuffer_.median();

            // No hard sync needed
            // Check if we need a samplerate correction (change playback speed (soft sync))
            auto miniMedian = miniBuffer_.median();
            if ((chronos::usec(shortMedian) > kCorrectionBegin) && (chronos::usec(miniMedian) > chronos::usec(50)) && (chronos::usec(age) > chronos::usec(50)))
            {
                double rate = (shortMedian / 100.) * 0.00005;
                rate = 1.0 - std::min(rate, 0.0005);
                // LOG(INFO, LOG_TAG) << "Rate: " << rate << "\n";
                // we are late (age > 0), this means we are not playing fast enough
                // => the real sample rate seems to be lower, we have to drop some frames
                corr_ = 1.0 / rate; // 0.9999
            }
            else if ((chronos::usec(shortMedian) < -kCorrectionBegin) && (chronos::usec(miniMedian) < -chronos::usec(50)) && (chronos::usec(age) < -chronos::usec(50)))
            {
                double rate = (-shortMedian / 100.) * 0.00005;
                rate = 1.0 + std::min(rate, 0.0005);
                // LOG(INFO, LOG_TAG) << "Rate: " << rate << "\n";
                // we are early (age < 0), this means we are playing too fast
                // => the real sample rate seems to be higher, we have to insert some frames
                corr_ = 1.0 / rate; // 1.0001
            }
        }

        updateBuffers(age.count());
    }

    void updateBuffers(chronos::usec::rep age)
    {
        miniBuffer_.add(age);
        shortBuffer_.add(age);
    }

    void resetBuffers()
    {
        miniBuffer_.clear();
        shortBuffer_.clear();
    }

    uint16_t frameSize_;
    uint32_t rate_;
    uint32_t chunkFrames_;
    double corr_ = 1.0;
    chronos::usec lastAge_ = chronos::usec::zero();

    uint32_t readFrames_ = 0;
    uint64_t readFramesCounter_ = 0;
    int64_t frameDelta_ = 0;
    std::chrono::time_point<std::chrono::steady_clock> startTime_;

    DoubleBuffer<chronos::usec::rep> miniBuffer_;
    DoubleBuffer<chronos::usec::rep> shortBuffer_;
};

}
