/***
    This file is part of snapcast
    Copyright (C) 2014-2025  Johannes Pohl
    Copyright (C) 2025  aanno <aannoaanno@gmail.com>

    This program is free software: you can redistribute it and/or modify
    it under the terms of the GNU General Public License as published by
    the Free Software Foundation, either version 3 of the License, or
    (at your option) any later version.

    This program is distributed in the hope that it will be useful,
    but WITHOUT ANY WARRANTY; without even the implied warranty of
    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
    GNU General Public License for more details.

    You should have received a copy of the GNU General Public License
    along with this program.  If not, see <http://www.gnu.org/licenses/>.
***/

// prototype/interface header file
#include "pipewire_stream.hpp"

// local headers
#include "common/aixlog.hpp"
#include "common/snap_exception.hpp"
#include "common/str_compat.hpp"

// 3rd party headers
#include <boost/asio/post.hpp>
#include <spa/debug/types.h>
#include <spa/param/audio/format-utils.h>
#include <spa/param/audio/type-info.h>
#include <spa/param/props.h>
#include <spa/utils/result.h>
#include <spa/utils/ringbuffer.h>
#include <spa/utils/ratelimit.h>

// standard headers
#include <algorithm>
#include <cerrno>
#include <cstring>
#include <memory>

using namespace std;
using namespace std::chrono_literals;

namespace streamreader
{

static constexpr auto LOG_TAG = "PipeWireStream";

#ifdef __clang__
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wgnu-statement-expression"
#endif

namespace
{
spa_audio_format sampleFormatToPipeWire(const SampleFormat& format)
{
    if (format.bits() == 8)
        return SPA_AUDIO_FORMAT_S8;
    else if (format.bits() == 16)
        return SPA_AUDIO_FORMAT_S16_LE;
    else if ((format.bits() == 24) && (format.sampleSize() == 4))
        return SPA_AUDIO_FORMAT_S24_LE;
    else if (format.bits() == 32)
        return SPA_AUDIO_FORMAT_S32_LE;
    else
        throw SnapException("Unsupported sample format: " + cpt::to_string(format.bits()));
}
} // namespace

PipeWireStream::PipeWireStream(PcmStream::Listener* pcmListener, boost::asio::io_context& ioc, const ServerSettings& server_settings, const StreamUri& uri,
                               PcmStream::Source source)
    : PcmStream(pcmListener, ioc, server_settings, uri, source), pw_main_loop_(nullptr), pw_context_(nullptr), pw_core_(nullptr), pw_stream_(nullptr),
      monotonic_regulator_(chunk_ms_, sampleFormat_),
      first_(true), silence_(0us), stream_state_(PW_STREAM_STATE_UNCONNECTED), running_(false)
{
    // Parse URI parameters
    target_device_ = uri_.getQuery("target", "");
    stream_name_ = uri_.getQuery("name", "Snapcast");
    send_silence_ = (uri_.getQuery("send_silence", "false") == "true");
    idle_threshold_ = std::chrono::milliseconds(std::max(cpt::stoi(uri_.getQuery("idle_threshold", "100")), 10));
    capture_sink_ = (uri_.getQuery("capture_sink", "false") == "true");

    // Initialize PipeWire
    pw_init(nullptr, nullptr);
}

PipeWireStream::~PipeWireStream()
{
    cleanup();
    pw_deinit();
}

void PipeWireStream::on_process(void* userdata)
{
    auto* stream = static_cast<PipeWireStream*>(userdata);
    stream->processAudio();
}

int PipeWireStream::on_paused([[maybe_unused]] struct spa_loop *loop,
                              [[maybe_unused]] bool async,
                              [[maybe_unused]] uint32_t seq,
                              [[maybe_unused]] const void *data,
                              [[maybe_unused]] size_t size,
                              void *user_data)
{
    auto* stream = static_cast<PipeWireStream*>(user_data);
    stream->paused();
    return 0;
}

void PipeWireStream::on_state_changed(void* userdata, enum pw_stream_state old, enum pw_stream_state state, const char* error)
{
    auto* stream = static_cast<PipeWireStream*>(userdata);
    stream->stream_state_ = state;

    LOG(INFO, LOG_TAG) << "Stream state changed: " << pw_stream_state_as_string(old) << " -> " << pw_stream_state_as_string(state) << "\n";

    if (error)
    {
        LOG(ERROR, LOG_TAG) << "Stream error: " << error << "\n";
    }

    switch (state)
    {
        case PW_STREAM_STATE_ERROR:
        case PW_STREAM_STATE_UNCONNECTED:
            stream->running_ = false;
            if (stream->pw_main_loop_)
                pw_main_loop_quit(stream->pw_main_loop_);
            break;
        case PW_STREAM_STATE_STREAMING:
            LOG(INFO, LOG_TAG) << "Stream is now streaming\n";
            break;
        case PW_STREAM_STATE_PAUSED:
            // Handle paused state on the same thread as processAudio()
            if (stream->pw_stream_)
                pw_loop_invoke(pw_stream_get_data_loop(stream->pw_stream_),
                    on_paused, 0, NULL, 0, false, stream);
            break;
        default:
            break;
    }
}

void PipeWireStream::on_param_changed(void* userdata, uint32_t id, const struct spa_pod* param)
{
    std::ignore = userdata; // Unused for now

    if (param == nullptr || id != SPA_PARAM_Format)
        return;

    struct spa_audio_info info;
    spa_zero(info);

    if (spa_format_parse(param, &info.media_type, &info.media_subtype) < 0)
        return;

    if (info.media_type != SPA_MEDIA_TYPE_audio || info.media_subtype != SPA_MEDIA_SUBTYPE_raw)
        return;

    if (spa_format_audio_raw_parse(param, &info.info.raw) < 0)
        return;

    LOG(INFO, LOG_TAG) << "Audio format: " << spa_debug_type_find_name(spa_type_audio_format, info.info.raw.format) << ", channels: " << info.info.raw.channels
                       << ", rate: " << info.info.raw.rate << "\n";
}

#define MAX_BUFFERS	64u

struct buffer {
    struct pw_buffer this_b;
    uint32_t id;
#define BUFFER_FLAG_MAPPED	(1 << 0)
#define BUFFER_FLAG_DEQUEUED	(1 << 1)
#define BUFFER_FLAG_ADDED	(1 << 2)
    uint32_t flags;
    struct spa_meta_busy *busy;
};

struct queue {
    uint32_t ids[MAX_BUFFERS];
    struct spa_ringbuffer ring;
    uint64_t incount;
    uint64_t outcount;
};

struct data {
    struct pw_context *context;
    struct spa_hook stream_listener;
};

#define MAX_PARAMS	32

struct pw_node_target {
    struct spa_list link;
    uint32_t flags;
    uint32_t id;
    char name[128];
    struct pw_impl_node *node;
    struct pw_node_activation *activation;
    struct spa_system *system;
    int fd;
    int (*trigger)(struct pw_node_target *t, uint64_t nsec);
    unsigned int active:1;
    unsigned int added:1;
};

struct pw_impl_node {
	struct pw_context *context;		/**< context object */
	struct spa_list link;		/**< link in context node_list */
	struct pw_global *global;	/**< global for this node */
	struct spa_hook global_listener;

	struct pw_properties *properties;	/**< properties of the node */

	struct pw_node_info info;		/**< introspectable node info */
	struct spa_param_info params[MAX_PARAMS];

	char *name;				/** for debug */

	uint32_t supports_lazy;		/**< lazy driver preference */
	uint32_t supports_request;	/**< request follower preference */

	uint32_t priority_driver;	/** priority for being driver */
	char **groups;			/** groups to schedule this node in */
	char **link_groups;		/** groups this node is linked to */
	char **sync_groups;		/** sync groups this node is in */
	uint64_t spa_flags;

	unsigned int registered:1;
	unsigned int active:1;		/**< if the node is active */
	unsigned int live:1;		/**< if the node is live */
	unsigned int driver:1;		/**< if the node can drive the graph */
	unsigned int exported:1;	/**< if the node is exported */
	unsigned int remote:1;		/**< if the node is implemented remotely */
	unsigned int driving:1;		/**< a driving node is one of the driver nodes that
					  *  is selected to drive the graph */
	unsigned int visited:1;		/**< for sorting */
	unsigned int want_driver:1;	/**< this node wants to be assigned to a driver */
	unsigned int in_passive:1;	/**< node input links should be passive */
	unsigned int out_passive:1;	/**< node output links should be passive */
	unsigned int runnable:1;	/**< node is runnable */
	unsigned int freewheel:1;	/**< if this is the freewheel driver */
	unsigned int loopchecked:1;	/**< for feedback loop checking */
	unsigned int always_process:1;	/**< this node wants to always be processing, even when idle */
	unsigned int lock_quantum:1;	/**< don't change graph quantum */
	unsigned int lock_rate:1;	/**< don't change graph rate */
	unsigned int transport_sync:1;	/**< supports transport sync */
	unsigned int target_pending:1;	/**< a quantum/rate update is pending */
	unsigned int moved:1;		/**< the node was moved drivers */
	unsigned int pause_on_idle:1;	/**< Pause processing when IDLE */
	unsigned int suspend_on_idle:1;
	unsigned int need_resume:1;
	unsigned int forced_rate:1;
	unsigned int forced_quantum:1;
	unsigned int trigger:1;		/**< has the TRIGGER property and needs an extra
					  *  trigger to start processing. */
	unsigned int can_suspend:1;
	unsigned int checked;		/**< for sorting */
	unsigned int sync:1;		/**< the sync-groups are active */
	unsigned int async:1;		/**< async processing, one cycle latency */
	unsigned int lazy:1;		/**< the graph is lazy scheduling */
	unsigned int exclusive:1;	/**< ports can only be linked once */
	unsigned int leaf:1;		/**< node only produces/consumes data */
	unsigned int reliable:1;	/**< ports need reliable tee */

	uint32_t transport;		/**< latest transport request */

	uint32_t port_user_data_size;	/**< extra size for port user data */

	struct spa_list driver_link;
	struct pw_impl_node *driver_node;
	struct spa_list follower_list;
	struct spa_list follower_link;

	struct spa_list sort_link;	/**< link used to sort nodes */

	struct spa_list peer_list;	/* list of peers */

	struct spa_node *node;		/**< SPA node implementation */
	struct spa_hook listener;

	struct spa_list input_ports;		/**< list of input ports */
	struct pw_map input_port_map;		/**< map from port_id to port */
	struct spa_list output_ports;		/**< list of output ports */
	struct pw_map output_port_map;		/**< map from port_id to port */

	struct spa_hook_list listener_list;
	struct spa_hook_list rt_listener_list;

	struct pw_loop *data_loop;		/**< the data loop for this node */

	struct spa_fraction latency;		/**< requested latency */
	struct spa_fraction max_latency;	/**< maximum latency */
	struct spa_fraction rate;		/**< requested rate */
	uint32_t force_quantum;			/**< forced quantum */
	uint32_t force_rate;			/**< forced rate */
	uint32_t stamp;				/**< stamp of last update */
	struct spa_source source;		/**< source to remotely trigger this node */
	struct pw_memblock *activation;
	struct {
		struct spa_io_clock *clock;	/**< io area of the clock or NULL */
		struct spa_io_position *position;

		struct spa_list target_list;		/* list of targets to signal after
							 * this node */
		struct spa_list input_mix;		/* our input ports (and mixers) */
		struct spa_list output_mix;		/* output ports (and mixers) */

		struct pw_node_target target;		/* our target that is signaled by the
							   driver */
		struct spa_list driver_link;		/* our link in driver */

		struct spa_ratelimit rate_limit;

		bool prepared;				/**< the node was added to loop */
	} rt;
	struct pw_node_peer *to_driver_peer;		/* node -> driver */
	struct pw_node_peer *from_driver_peer;		/* driver -> node */
	struct spa_fraction target_rate;
	uint64_t target_quantum;

	uint64_t driver_start;
	uint64_t elapsed;		/* elapsed time in playing */

	void *user_data;                /**< extra user data */
};

struct pw_stream {
    struct pw_core *core;			/**< the owner core */
    struct spa_hook core_listener;

    struct spa_list link;			/**< link in the core */

    char *name;				/**< the name of the stream */
    struct pw_properties *properties;	/**< properties of the stream */

    uint32_t node_id;			/**< node id for remote node, available from
                                              *  CONFIGURE state and higher */
    enum pw_stream_state state;		/**< stream state */
    char *error;				/**< error reason when state is in error */
    int error_res;				/**< error code when in error */

    struct spa_hook_list listener_list;

    struct pw_proxy *proxy;
    struct spa_hook proxy_listener;

    struct pw_impl_node *node;
    struct spa_hook node_listener;
    struct spa_hook node_rt_listener;

    struct spa_list controls;
};

struct stream {
    struct pw_stream this_s;

    const char *path;

    struct pw_context *context;

    struct pw_loop *main_loop;
    struct pw_loop *data_loop;

    enum spa_direction direction;
    enum pw_stream_flags flags;

    struct spa_node impl_node;
    struct spa_node_methods node_methods;
    struct spa_hook_list hooks;
    struct spa_callbacks callbacks;

    struct spa_io_buffers *io;
    struct spa_io_rate_match *rate_match;
    uint32_t rate_queued;
    uint32_t have_requested;
    uint64_t rate_size;

    uint64_t port_change_mask_all;
    struct spa_port_info port_info;
    struct pw_properties *port_props;
#define PORT_EnumFormat		0
#define PORT_Meta		1
#define PORT_IO			2
#define PORT_Format		3
#define PORT_Buffers		4
#define PORT_Latency		5
#define PORT_Tag		6
#define PORT_Capability		7
#define PORT_PeerCapability	8
#define N_PORT_PARAMS		9
    struct spa_param_info port_params[N_PORT_PARAMS];

    struct spa_list param_list;

    uint64_t change_mask_all;
    struct spa_node_info info;
#define NODE_PropInfo		0
#define NODE_Props		1
#define NODE_EnumFormat		2
#define NODE_Format		3
#define NODE_ProcessLatency	4
#define N_NODE_PARAMS		5
    struct spa_param_info params[N_NODE_PARAMS];

    uint32_t media_type;
    uint32_t media_subtype;

    struct buffer buffers[MAX_BUFFERS];
    uint32_t n_buffers;

    struct queue dequeued;
    struct queue queued;

    struct data data;
    uintptr_t seq;
    struct pw_time time;
    uint64_t base_pos;
    uint32_t clock_id;
    struct spa_latency_info latency;
    uint64_t quantum;

    struct spa_callbacks rt_callbacks;

    unsigned int have_peer_capability:1;
    unsigned int disconnecting:1;
    unsigned int disconnect_core:1;
    unsigned int draining:1;
    unsigned int drained:1;
    unsigned int allow_mlock:1;
    unsigned int warn_mlock:1;
    unsigned int using_trigger:1;
    unsigned int trigger:1;
    unsigned int early_process:1;
    unsigned int trigger_done_rt:1;
    int in_set_param;
    int in_emit_param_changed;
    int pending_drain;

    int in_trigger;
};

void PipeWireStream::processAudio()
{
    if (!running_)
        return;

    struct stream* impl = reinterpret_cast<stream*>(pw_stream_);
    double rate_diff = impl->this_s.node->rt.position->clock.rate_diff;
    struct pw_buffer* b = pw_stream_dequeue_buffer(pw_stream_);
    if (b == nullptr)
    {
        LOG(WARNING, LOG_TAG) << "No buffer available\n";
        return;
    }

    struct spa_buffer* buf = b->buffer;
    struct spa_data* d = &buf->datas[0];

    if (d->data == nullptr)
    {
        LOG(WARNING, LOG_TAG) << "Buffer data is null\n";
        pw_stream_queue_buffer(pw_stream_, b);
        return;
    }

    uint32_t offset = std::min(d->chunk->offset, d->maxsize);
    uint32_t size = std::min(d->chunk->size, d->maxsize - offset);

    if (size == 0)
    {
        pw_stream_queue_buffer(pw_stream_, b);
        return;
    }

    auto* data = static_cast<uint8_t*>(d->data) + offset;

    monotonic_regulator_.updateFrameDelta(size / sampleFormat_.frameSize(), tvEncodedChunk_);

    // Process data in chunks
    {
        std::lock_guard<std::mutex> lock(buffer_mutex_);
        temp_buffer_.insert(temp_buffer_.end(), data, data + size);

        // Process complete chunks
        const uint32_t readSize = monotonic_regulator_.getReadSize();
        while (temp_buffer_.size() >= readSize)
        {
            // Copy data to chunk
            monotonic_regulator_.regulateFrames(temp_buffer_.data(), readSize, reinterpret_cast<uint8_t*>(chunk_->payload), chunk_->payloadSize);
            temp_buffer_.erase(temp_buffer_.begin(), temp_buffer_.begin() + readSize);

            // Check for silence
            if (false && isSilent(*chunk_))
            {
                silence_ += chunk_->duration<std::chrono::microseconds>();
                if (silence_ > idle_threshold_)
                {
                    setState(ReaderState::kIdle);
                    monotonic_regulator_.reset();
                }
            }
            else
            {
                silence_ = 0ms;
                if ((state_ == ReaderState::kIdle) && !send_silence_)
                    first_ = true;
                setState(ReaderState::kPlaying);
            }

            // Send chunk if playing or sending silence
            if ((state_ == ReaderState::kPlaying) || ((state_ == ReaderState::kIdle) && send_silence_))
            {
                if (first_)
                {
                    first_ = false;
                    std::chrono::time_point<std::chrono::steady_clock> startTime = std::chrono::steady_clock::now();
                    tvEncodedChunk_ = startTime - chunk_->duration<std::chrono::nanoseconds>();
                    monotonic_regulator_.init(startTime);
                }
                if (drift_reports_ % 50 == 0)
                {
                    auto microsecondDrift = std::chrono::duration_cast<std::chrono::microseconds>(tvEncodedChunk_ - std::chrono::steady_clock::now()).count();
                    LOG(INFO, LOG_TAG) << "Drift: " << microsecondDrift
                        << "us, rateDiff: " << rate_diff
                        << ", corr: " << monotonic_regulator_.corr_
                        << ", frameDelta: " << monotonic_regulator_.frameDelta_
                        << ", readFrames: " << monotonic_regulator_.readFrames_
                        << ", age: " << monotonic_regulator_.lastAge_.count() << "us\n";
                }
                ++drift_reports_;

                // Post to the strand to ensure thread safety
                boost::asio::post(strand_, [this, chunk = *chunk_]() mutable { chunkRead(chunk); });
            }
        }
    }

    pw_stream_queue_buffer(pw_stream_, b);
}

void PipeWireStream::paused()
{
    if (!running_)
        return;

    setState(ReaderState::kIdle);
    monotonic_regulator_.reset();
}

void PipeWireStream::on_core_info(void* userdata, const struct pw_core_info* info)
{
    std::ignore = userdata; // Unused
    LOG(DEBUG, LOG_TAG) << "Core info: " << info->name << " version " << info->version << "\n";
}

void PipeWireStream::on_core_error(void* userdata, uint32_t id, int seq, int res, const char* message)
{
    auto* stream = static_cast<PipeWireStream*>(userdata);

    LOG(ERROR, LOG_TAG) << "Core error: id=" << id << " seq=" << seq << " res=" << res << " (" << spa_strerror(res) << "): " << message << "\n";

    if (id == PW_ID_CORE && res == -EPIPE)
    {
        stream->running_ = false;
        if (stream->pw_main_loop_)
            pw_main_loop_quit(stream->pw_main_loop_);
    }
}

void PipeWireStream::start()
{
    LOG(DEBUG, LOG_TAG) << "Start, sampleformat: " << sampleFormat_.toString() << "\n";

    initPipeWire();
    first_ = true;
    tvEncodedChunk_ = std::chrono::steady_clock::now();
    running_ = true;
    PcmStream::start();

    // Run PipeWire main loop in a separate thread
    pw_thread_ = std::thread([this]() { pw_main_loop_run(pw_main_loop_); });
}

void PipeWireStream::cleanup()
{
    running_ = false;

    if (pw_main_loop_)
    {
        pw_main_loop_quit(pw_main_loop_);
    }

    if (pw_thread_.joinable())
    {
        pw_thread_.join();
    }

    PcmStream::stop();
    uninitPipeWire();
}

void PipeWireStream::stop()
{
    cleanup();
}

void PipeWireStream::initPipeWire()
{
    int res;
    std::array<const struct spa_pod*, 1> params;
    std::array<uint8_t, 1024> buffer;
    struct spa_pod_builder b;

#pragma GCC diagnostic push
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic ignored "-Wmaybe-uninitialized"
#endif
    spa_pod_builder_init(&b, buffer.data(), buffer.size());
#pragma GCC diagnostic pop

    // Create main loop
    pw_main_loop_ = pw_main_loop_new(nullptr);
    if (!pw_main_loop_)
        throw SnapException("Failed to create PipeWire main loop");

    // Create context
    pw_context_ = pw_context_new(pw_main_loop_get_loop(pw_main_loop_), nullptr, 0);
    if (!pw_context_)
    {
        pw_main_loop_destroy(pw_main_loop_);
        pw_main_loop_ = nullptr;
        throw SnapException("Failed to create PipeWire context");
    }

    // Connect to PipeWire daemon
    pw_core_ = pw_context_connect(pw_context_, nullptr, 0);
    if (!pw_core_)
    {
        pw_context_destroy(pw_context_);
        pw_context_ = nullptr;
        pw_main_loop_destroy(pw_main_loop_);
        pw_main_loop_ = nullptr;
        throw SnapException("Failed to connect to PipeWire daemon");
    }

    // Set up core events
    spa_zero(core_events_);
    core_events_.version = PW_VERSION_CORE_EVENTS;
    core_events_.info = on_core_info;
    core_events_.error = on_core_error;
    pw_core_add_listener(pw_core_, &core_listener_, &core_events_, this);

    // Set up stream properties
    auto* props = pw_properties_new(PW_KEY_MEDIA_TYPE, "Audio", PW_KEY_MEDIA_CATEGORY, "Capture", PW_KEY_MEDIA_ROLE, "Music", PW_KEY_APP_NAME, "Snapcast",
                                    PW_KEY_MEDIA_CLASS, "Audio/Sink", PW_KEY_NODE_NAME, stream_name_.c_str(), nullptr);

    if (!target_device_.empty())
    {
#if PW_CHECK_VERSION(0, 3, 64)
        pw_properties_set(props, PW_KEY_TARGET_OBJECT, target_device_.c_str());
#else
        pw_properties_set(props, PW_KEY_NODE_TARGET, target_device_.c_str());
#endif
    }

    if (capture_sink_)
    {
        pw_properties_set(props, "stream.capture.sink", "true");
    }

    // Set latency
    pw_properties_setf(props, PW_KEY_NODE_LATENCY, "%u/%u", static_cast<unsigned int>(chunk_ms_ * sampleFormat_.rate() / 1000), sampleFormat_.rate());

    // Create stream, props ownership transferred to stream
    pw_stream_ = pw_stream_new(pw_core_, stream_name_.c_str(), props);

    if (!pw_stream_)
    {
        spa_hook_remove(&core_listener_);
        pw_core_disconnect(pw_core_);
        pw_core_ = nullptr;
        pw_context_destroy(pw_context_);
        pw_context_ = nullptr;
        pw_main_loop_destroy(pw_main_loop_);
        pw_main_loop_ = nullptr;
        throw SnapException("Failed to create PipeWire stream");
    }

    // Set up stream events
    spa_zero(stream_events_);
    stream_events_.version = PW_VERSION_STREAM_EVENTS;
    stream_events_.process = on_process;
    stream_events_.state_changed = on_state_changed;
    stream_events_.param_changed = on_param_changed;

    pw_stream_add_listener(pw_stream_, &stream_listener_, &stream_events_, this);

    // Set up audio format
    struct spa_audio_info_raw spa_audio_info = {};
    spa_audio_info.flags = SPA_AUDIO_FLAG_NONE;
    spa_audio_info.format = sampleFormatToPipeWire(sampleFormat_);
    spa_audio_info.rate = sampleFormat_.rate();
    spa_audio_info.channels = sampleFormat_.channels();

    // Set channel positions (stereo by default)
    if (sampleFormat_.channels() == 2)
    {
        spa_audio_info.position[0] = SPA_AUDIO_CHANNEL_FL;
        spa_audio_info.position[1] = SPA_AUDIO_CHANNEL_FR;
    }
    else if (sampleFormat_.channels() == 1)
    {
        spa_audio_info.position[0] = SPA_AUDIO_CHANNEL_MONO;
    }

    // Build format parameters
    params[0] = spa_format_audio_raw_build(&b, SPA_PARAM_EnumFormat, &spa_audio_info);

    // Connect stream
    // NOLINTBEGIN(clang-analyzer-optin.core.EnumCastOutOfRange)
    auto flags = static_cast<pw_stream_flags>(PW_STREAM_FLAG_AUTOCONNECT | PW_STREAM_FLAG_MAP_BUFFERS | PW_STREAM_FLAG_RT_PROCESS);
    // NOLINTEND(clang-analyzer-optin.core.EnumCastOutOfRange)

    res = pw_stream_connect(pw_stream_, PW_DIRECTION_INPUT, PW_ID_ANY, flags, params.data(), params.size());

    if (res < 0)
    {
        spa_hook_remove(&stream_listener_);
        pw_stream_destroy(pw_stream_);
        pw_stream_ = nullptr;
        spa_hook_remove(&core_listener_);
        pw_core_disconnect(pw_core_);
        pw_core_ = nullptr;
        pw_context_destroy(pw_context_);
        pw_context_ = nullptr;
        pw_main_loop_destroy(pw_main_loop_);
        pw_main_loop_ = nullptr;
        throw SnapException("Failed to connect PipeWire stream: " + std::string(spa_strerror(res)));
    }

    // Clear temporary buffer
    temp_buffer_.clear();
    temp_buffer_.reserve(chunk_->payloadSize * 2);

    LOG(INFO, LOG_TAG) << "PipeWire stream initialized successfully\n";
}

void PipeWireStream::uninitPipeWire()
{
    if (pw_stream_)
    {
        spa_hook_remove(&stream_listener_);
        pw_stream_disconnect(pw_stream_);
        pw_stream_destroy(pw_stream_);
        pw_stream_ = nullptr;
    }

    if (pw_core_)
    {
        spa_hook_remove(&core_listener_);
        pw_core_disconnect(pw_core_);
        pw_core_ = nullptr;
    }

    if (pw_context_)
    {
        pw_context_destroy(pw_context_);
        pw_context_ = nullptr;
    }

    if (pw_main_loop_)
    {
        pw_main_loop_destroy(pw_main_loop_);
        pw_main_loop_ = nullptr;
    }
}

#ifdef __clang__
#pragma GCC diagnostic pop
#endif


} // namespace streamreader
