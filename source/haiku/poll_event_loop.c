/**
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0.
 */

#include <aws/cal/cal.h>
#include <aws/common/atomics.h>
#include <aws/common/clock.h>
#include <aws/common/mutex.h>
#include <aws/common/task_scheduler.h>
#include <aws/common/thread.h>
#include <aws/io/event_loop.h>
#include <aws/io/logging.h>
#include <aws/io/private/event_loop_impl.h>

#include <errno.h>
#include <limits.h>
#include <poll.h>
#include <unistd.h>

/*
 * poll()-based event loop for Haiku / DeBeOS.
 *
 * Why this exists, and why it is modelled on the epoll backend rather than the kqueue one:
 * Haiku ships <sys/event.h> (kqueue) through libbsd, and it compiles and links, but it does
 * not drive sockets -- in the real long-lived aws-c-io loop a connected socket's write
 * readiness never surfaces (see felipedbene/Haiku-Graviton#1203 for the full diagnosis of the
 * two kqueue quirks). Haiku has no <sys/epoll.h>, so the epoll backend cannot be reused
 * directly. poll() is present and reports POLLOUT on a connected socket immediately and
 * reliably. poll() is level-triggered, so -- exactly like epoll's level behaviour and unlike
 * the kqueue EV_CLEAR edge behaviour -- readiness that is not fully consumed is simply
 * reported again on the next wait. That is what defeats both kqueue quirks.
 *
 * Design note vs epoll: epoll keeps the fd->subscription map inside the kernel (epoll_ctl),
 * so each wait returns only the ready descriptors. poll() takes the full descriptor set on
 * every call and has no kernel-side registry, so this backend keeps the canonical set of
 * subscriptions in a dynamic array and rebuilds the contiguous struct pollfd[] buffer it
 * hands to poll() on every tick. Subscribe/unsubscribe only ever run on the event-loop
 * thread (the same contract the epoll backend relies on when it calls epoll_ctl without a
 * lock), so the subscription array needs no lock; only the cross-thread task pre-queue does.
 */

static void s_start_destroy(struct aws_event_loop *event_loop);
static void s_complete_destroy(struct aws_event_loop *event_loop);
static int s_run(struct aws_event_loop *event_loop);
static int s_stop(struct aws_event_loop *event_loop);
static int s_wait_for_stop_completion(struct aws_event_loop *event_loop);
static void s_schedule_task_now(struct aws_event_loop *event_loop, struct aws_task *task);
static void s_schedule_task_now_serialized(struct aws_event_loop *event_loop, struct aws_task *task);
static void s_schedule_task_future(struct aws_event_loop *event_loop, struct aws_task *task, uint64_t run_at_nanos);
static void s_cancel_task(struct aws_event_loop *event_loop, struct aws_task *task);
static int s_connect_to_io_completion_port(struct aws_event_loop *event_loop, struct aws_io_handle *handle) {
    (void)handle;
    AWS_LOGF_ERROR(
        AWS_LS_IO_EVENT_LOOP,
        "id=%p: connect_to_io_completion_port() is not supported using Poll Event Loops",
        (void *)event_loop);
    return aws_raise_error(AWS_ERROR_PLATFORM_NOT_SUPPORTED);
}
static int s_subscribe_to_io_events(
    struct aws_event_loop *event_loop,
    struct aws_io_handle *handle,
    int events,
    aws_event_loop_on_event_fn *on_event,
    void *user_data);
static int s_unsubscribe_from_io_events(struct aws_event_loop *event_loop, struct aws_io_handle *handle);
static int s_update_io_event_subscription(struct aws_event_loop *event_loop, struct aws_io_handle *handle, int events);
static void s_free_io_event_resources(void *user_data);
static bool s_is_on_callers_thread(struct aws_event_loop *event_loop);

static void aws_event_loop_thread(void *args);

static struct aws_event_loop_vtable s_vtable = {
    .start_destroy = s_start_destroy,
    .complete_destroy = s_complete_destroy,
    .run = s_run,
    .stop = s_stop,
    .wait_for_stop_completion = s_wait_for_stop_completion,
    .schedule_task_now = s_schedule_task_now,
    .schedule_task_now_serialized = s_schedule_task_now_serialized,
    .schedule_task_future = s_schedule_task_future,
    .cancel_task = s_cancel_task,
    .connect_to_io_completion_port = s_connect_to_io_completion_port,
    .subscribe_to_io_events = s_subscribe_to_io_events,
    .unsubscribe_from_io_events = s_unsubscribe_from_io_events,
    .update_io_event_subscription = s_update_io_event_subscription,
    .free_io_event_resources = s_free_io_event_resources,
    .is_on_callers_thread = s_is_on_callers_thread,
};

struct poll_loop {
    struct aws_task_scheduler scheduler;
    struct aws_thread thread_created_on;
    struct aws_thread_options thread_options;
    aws_thread_id_t thread_joined_to;
    struct aws_atomic_var running_thread_id;
    struct aws_io_handle read_task_handle;
    struct aws_io_handle write_task_handle;
    struct aws_mutex task_pre_queue_mutex;
    struct aws_linked_list task_pre_queue;
    struct aws_task stop_task;
    struct aws_atomic_var stop_task_ptr;

    /* Canonical set of live subscriptions (struct poll_event_data *), mutated only on the
     * event-loop thread. Rebuilt into s_pollfds + s_snapshot each tick before poll(). */
    struct aws_array_list subscriptions;
    /* Scratch buffers reused each tick. s_pollfds[i] corresponds to s_snapshot[i]. */
    struct aws_array_list pollfds;  /* struct pollfd, by value */
    struct aws_array_list snapshot; /* struct poll_event_data *, by value */

    bool should_process_task_pre_queue;
    bool should_continue;
};

struct poll_event_data {
    struct aws_allocator *alloc;
    struct aws_io_handle *handle;
    aws_event_loop_on_event_fn *on_event;
    void *user_data;
    int events; /* requested AWS_IO_EVENT_TYPE_* mask */
    struct aws_task cleanup_task;
    bool is_subscribed; /* false when unsubscribed but struct not yet freed */
};

/* default timeout is 100 seconds */
enum {
    DEFAULT_TIMEOUT = 100 * 1000,
};

int aws_open_nonblocking_posix_pipe(int pipe_fds[2]);

struct aws_event_loop *aws_event_loop_new_with_poll(
    struct aws_allocator *alloc,
    const struct aws_event_loop_options *options) {
    AWS_PRECONDITION(options);
    AWS_PRECONDITION(options->clock);

    struct aws_event_loop *loop = aws_mem_calloc(alloc, 1, sizeof(struct aws_event_loop));
    if (!loop) {
        return NULL;
    }

    AWS_LOGF_INFO(AWS_LS_IO_EVENT_LOOP, "id=%p: Initializing level-triggered poll() event-loop", (void *)loop);
    if (aws_event_loop_init_base(loop, alloc, options->clock)) {
        goto clean_up_loop;
    }

    struct poll_loop *poll_loop = aws_mem_calloc(alloc, 1, sizeof(struct poll_loop));
    if (!poll_loop) {
        goto cleanup_base_loop;
    }

    if (options->thread_options) {
        poll_loop->thread_options = *options->thread_options;
    } else {
        poll_loop->thread_options = *aws_default_thread_options();
    }

    aws_atomic_init_ptr(&poll_loop->running_thread_id, NULL);
    aws_linked_list_init(&poll_loop->task_pre_queue);
    poll_loop->task_pre_queue_mutex = (struct aws_mutex)AWS_MUTEX_INIT;
    aws_atomic_init_ptr(&poll_loop->stop_task_ptr, NULL);

    poll_loop->read_task_handle.data.fd = -1;
    poll_loop->write_task_handle.data.fd = -1;

    if (aws_array_list_init_dynamic(
            &poll_loop->subscriptions, alloc, 8, sizeof(struct poll_event_data *))) {
        goto clean_up_poll_loop;
    }
    if (aws_array_list_init_dynamic(&poll_loop->pollfds, alloc, 8, sizeof(struct pollfd))) {
        goto clean_up_subscriptions;
    }
    if (aws_array_list_init_dynamic(
            &poll_loop->snapshot, alloc, 8, sizeof(struct poll_event_data *))) {
        goto clean_up_pollfds;
    }

    if (aws_thread_init(&poll_loop->thread_created_on, alloc)) {
        goto clean_up_snapshot;
    }

    int pipe_fds[2] = {0};
    if (aws_open_nonblocking_posix_pipe(pipe_fds)) {
        AWS_LOGF_FATAL(AWS_LS_IO_EVENT_LOOP, "id=%p: failed to open cross-thread pipe handle.", (void *)loop);
        goto clean_up_thread;
    }
    AWS_LOGF_TRACE(
        AWS_LS_IO_EVENT_LOOP, "id=%p: pipe descriptors read %d, write %d.", (void *)loop, pipe_fds[0], pipe_fds[1]);
    poll_loop->read_task_handle.data.fd = pipe_fds[0];
    poll_loop->write_task_handle.data.fd = pipe_fds[1];

    if (aws_task_scheduler_init(&poll_loop->scheduler, alloc)) {
        goto clean_up_pipe;
    }

    poll_loop->should_continue = false;

    loop->impl_data = poll_loop;
    loop->vtable = &s_vtable;
    loop->base_elg = options->parent_elg;

    return loop;

clean_up_pipe:
    close(poll_loop->read_task_handle.data.fd);
    close(poll_loop->write_task_handle.data.fd);

clean_up_thread:
    aws_thread_clean_up(&poll_loop->thread_created_on);

clean_up_snapshot:
    aws_array_list_clean_up(&poll_loop->snapshot);

clean_up_pollfds:
    aws_array_list_clean_up(&poll_loop->pollfds);

clean_up_subscriptions:
    aws_array_list_clean_up(&poll_loop->subscriptions);

clean_up_poll_loop:
    aws_mem_release(alloc, poll_loop);

cleanup_base_loop:
    aws_event_loop_clean_up_base(loop);

clean_up_loop:
    aws_mem_release(alloc, loop);

    return NULL;
}

static void s_start_destroy(struct aws_event_loop *event_loop) {
    (void)event_loop;
}

static void s_complete_destroy(struct aws_event_loop *event_loop) {
    AWS_LOGF_INFO(AWS_LS_IO_EVENT_LOOP, "id=%p: Destroying event_loop", (void *)event_loop);

    struct poll_loop *poll_loop = event_loop->impl_data;

    /* we don't know if stop() has been called by someone else, just call stop() again and wait. */
    aws_event_loop_stop(event_loop);
    s_wait_for_stop_completion(event_loop);

    /* setting this so that canceled tasks don't blow up when asking if they're on the event-loop thread. */
    poll_loop->thread_joined_to = aws_thread_current_thread_id();
    aws_atomic_store_ptr(&poll_loop->running_thread_id, &poll_loop->thread_joined_to);
    aws_task_scheduler_clean_up(&poll_loop->scheduler);

    while (!aws_linked_list_empty(&poll_loop->task_pre_queue)) {
        struct aws_linked_list_node *node = aws_linked_list_pop_front(&poll_loop->task_pre_queue);
        struct aws_task *task = AWS_CONTAINER_OF(node, struct aws_task, node);
        task->fn(task, task->arg, AWS_TASK_STATUS_CANCELED);
    }

    aws_thread_clean_up(&poll_loop->thread_created_on);

    close(poll_loop->read_task_handle.data.fd);
    close(poll_loop->write_task_handle.data.fd);

    aws_array_list_clean_up(&poll_loop->snapshot);
    aws_array_list_clean_up(&poll_loop->pollfds);
    aws_array_list_clean_up(&poll_loop->subscriptions);

    aws_mem_release(event_loop->alloc, poll_loop);
    aws_event_loop_clean_up_base(event_loop);
    aws_mem_release(event_loop->alloc, event_loop);
}

static int s_run(struct aws_event_loop *event_loop) {
    struct poll_loop *poll_loop = event_loop->impl_data;

    AWS_LOGF_INFO(AWS_LS_IO_EVENT_LOOP, "id=%p: Starting event-loop thread.", (void *)event_loop);

    poll_loop->should_continue = true;
    aws_thread_increment_unjoined_count();
    if (aws_thread_launch(
            &poll_loop->thread_created_on, &aws_event_loop_thread, event_loop, &poll_loop->thread_options)) {

        aws_thread_decrement_unjoined_count();
        AWS_LOGF_FATAL(AWS_LS_IO_EVENT_LOOP, "id=%p: thread creation failed.", (void *)event_loop);
        poll_loop->should_continue = false;
        return AWS_OP_ERR;
    }

    return AWS_OP_SUCCESS;
}

static void s_stop_task(struct aws_task *task, void *args, enum aws_task_status status) {
    (void)task;
    struct aws_event_loop *event_loop = args;
    struct poll_loop *poll_loop = event_loop->impl_data;

    /* now okay to reschedule stop tasks. */
    aws_atomic_store_ptr(&poll_loop->stop_task_ptr, NULL);
    if (status == AWS_TASK_STATUS_RUN_READY) {
        poll_loop->should_continue = false;
    }
}

static int s_stop(struct aws_event_loop *event_loop) {
    struct poll_loop *poll_loop = event_loop->impl_data;

    void *expected_ptr = NULL;
    bool update_succeeded =
        aws_atomic_compare_exchange_ptr(&poll_loop->stop_task_ptr, &expected_ptr, &poll_loop->stop_task);
    if (!update_succeeded) {
        /* the stop task is already scheduled. */
        return AWS_OP_SUCCESS;
    }
    AWS_LOGF_INFO(AWS_LS_IO_EVENT_LOOP, "id=%p: Stopping event-loop thread.", (void *)event_loop);
    aws_task_init(&poll_loop->stop_task, s_stop_task, event_loop, "poll_event_loop_stop");
    s_schedule_task_now(event_loop, &poll_loop->stop_task);

    return AWS_OP_SUCCESS;
}

static int s_wait_for_stop_completion(struct aws_event_loop *event_loop) {
    struct poll_loop *poll_loop = event_loop->impl_data;

    if (aws_thread_get_detach_state(&poll_loop->thread_created_on) == AWS_THREAD_NOT_CREATED) {
        return AWS_OP_SUCCESS;
    }

    int result = aws_thread_join(&poll_loop->thread_created_on);
    aws_thread_decrement_unjoined_count();
    return result;
}

static void s_schedule_task_cross_thread(
    struct aws_event_loop *event_loop,
    struct aws_task *task,
    uint64_t run_at_nanos) {
    struct poll_loop *poll_loop = event_loop->impl_data;

    AWS_LOGF_TRACE(
        AWS_LS_IO_EVENT_LOOP,
        "id=%p: Scheduling %s task %p cross-thread for timestamp %llu",
        (void *)event_loop,
        task->type_tag,
        (void *)task,
        (unsigned long long)run_at_nanos);
    task->timestamp = run_at_nanos;
    aws_mutex_lock(&poll_loop->task_pre_queue_mutex);

    uint64_t counter = 1;

    bool is_first_task = aws_linked_list_empty(&poll_loop->task_pre_queue);

    aws_linked_list_push_back(&poll_loop->task_pre_queue, &task->node);

    /* if the list was not empty, we already have a pending read on the pipe, no need to write again. */
    if (is_first_task) {
        AWS_LOGF_TRACE(AWS_LS_IO_EVENT_LOOP, "id=%p: Waking up event-loop thread", (void *)event_loop);
        ssize_t do_not_care = write(poll_loop->write_task_handle.data.fd, (void *)&counter, sizeof(counter));
        (void)do_not_care;
    }

    aws_mutex_unlock(&poll_loop->task_pre_queue_mutex);
}

static void s_schedule_task_common(struct aws_event_loop *event_loop, struct aws_task *task, uint64_t run_at_nanos) {
    struct poll_loop *poll_loop = event_loop->impl_data;

    /* if event loop and the caller are the same thread, just schedule and be done with it. */
    if (s_is_on_callers_thread(event_loop)) {
        AWS_LOGF_TRACE(
            AWS_LS_IO_EVENT_LOOP,
            "id=%p: scheduling %s task %p in-thread for timestamp %llu",
            (void *)event_loop,
            task->type_tag,
            (void *)task,
            (unsigned long long)run_at_nanos);
        if (run_at_nanos == 0) {
            aws_task_scheduler_schedule_now(&poll_loop->scheduler, task);
        } else {
            aws_task_scheduler_schedule_future(&poll_loop->scheduler, task, run_at_nanos);
        }
        return;
    }

    s_schedule_task_cross_thread(event_loop, task, run_at_nanos);
}

static void s_schedule_task_now(struct aws_event_loop *event_loop, struct aws_task *task) {
    s_schedule_task_common(event_loop, task, 0 /* zero denotes "now" task */);
}

static void s_schedule_task_now_serialized(struct aws_event_loop *event_loop, struct aws_task *task) {
    s_schedule_task_cross_thread(event_loop, task, 0);
}

static void s_schedule_task_future(struct aws_event_loop *event_loop, struct aws_task *task, uint64_t run_at_nanos) {
    s_schedule_task_common(event_loop, task, run_at_nanos);
}

static void s_cancel_task(struct aws_event_loop *event_loop, struct aws_task *task) {
    AWS_LOGF_TRACE(
        AWS_LS_IO_EVENT_LOOP, "id=%p: cancelling %s task %p", (void *)event_loop, task->type_tag, (void *)task);
    struct poll_loop *poll_loop = event_loop->impl_data;
    aws_task_scheduler_cancel_task(&poll_loop->scheduler, task);
}

static int s_subscribe_to_io_events(
    struct aws_event_loop *event_loop,
    struct aws_io_handle *handle,
    int events,
    aws_event_loop_on_event_fn *on_event,
    void *user_data) {

    AWS_LOGF_TRACE(AWS_LS_IO_EVENT_LOOP, "id=%p: subscribing to events on fd %d", (void *)event_loop, handle->data.fd);
    struct poll_loop *poll_loop = event_loop->impl_data;

    struct poll_event_data *poll_event_data = aws_mem_calloc(event_loop->alloc, 1, sizeof(struct poll_event_data));
    if (!poll_event_data) {
        return AWS_OP_ERR;
    }

    poll_event_data->alloc = event_loop->alloc;
    poll_event_data->user_data = user_data;
    poll_event_data->handle = handle;
    poll_event_data->on_event = on_event;
    poll_event_data->events = events;
    poll_event_data->is_subscribed = true;

    if (aws_array_list_push_back(&poll_loop->subscriptions, &poll_event_data)) {
        AWS_LOGF_ERROR(
            AWS_LS_IO_EVENT_LOOP, "id=%p: failed to subscribe to events on fd %d", (void *)event_loop, handle->data.fd);
        aws_mem_release(event_loop->alloc, poll_event_data);
        return AWS_OP_ERR;
    }

    handle->additional_data = poll_event_data;
    return AWS_OP_SUCCESS;
}

static void s_free_io_event_resources(void *user_data) {
    struct poll_event_data *event_data = user_data;
    aws_mem_release(event_data->alloc, (void *)event_data);
}

static void s_unsubscribe_cleanup_task(struct aws_task *task, void *arg, enum aws_task_status status) {
    (void)task;
    (void)status;
    struct poll_event_data *event_data = (struct poll_event_data *)arg;
    s_free_io_event_resources(event_data);
}

static int s_unsubscribe_from_io_events(struct aws_event_loop *event_loop, struct aws_io_handle *handle) {
    AWS_LOGF_TRACE(
        AWS_LS_IO_EVENT_LOOP, "id=%p: un-subscribing from events on fd %d", (void *)event_loop, handle->data.fd);
    struct poll_loop *poll_loop = event_loop->impl_data;

    AWS_ASSERT(handle->additional_data);
    struct poll_event_data *additional_handle_data = handle->additional_data;

    /* Drop it from the canonical set so the next tick's poll() no longer watches it. The set
     * is only ever mutated here and in subscribe, both on the event-loop thread. */
    size_t count = aws_array_list_length(&poll_loop->subscriptions);
    for (size_t i = 0; i < count; ++i) {
        struct poll_event_data *entry = NULL;
        aws_array_list_get_at(&poll_loop->subscriptions, &entry, i);
        if (entry == additional_handle_data) {
            /* order does not matter; swap the tail into this slot and shrink. */
            struct poll_event_data *tail = NULL;
            aws_array_list_get_at(&poll_loop->subscriptions, &tail, count - 1);
            aws_array_list_set_at(&poll_loop->subscriptions, &tail, i);
            aws_array_list_pop_back(&poll_loop->subscriptions);
            break;
        }
    }

    /* We can't free yet: we may be mid-tick with more events to dispatch from the snapshot.
     * Mark unsubscribed and defer the free to a scheduled task, same as the epoll backend. */
    additional_handle_data->is_subscribed = false;

    aws_task_init(
        &additional_handle_data->cleanup_task,
        s_unsubscribe_cleanup_task,
        additional_handle_data,
        "poll_event_loop_unsubscribe_cleanup");
    s_schedule_task_now(event_loop, &additional_handle_data->cleanup_task);

    handle->additional_data = NULL;
    return AWS_OP_SUCCESS;
}

/* Change which event types an already-subscribed handle is watched for. The next tick's
 * s_build_poll_set() rebuilds the pollfd[] from this mask, so dropping AWS_IO_EVENT_TYPE_WRITABLE
 * here stops poll() from requesting POLLOUT on that fd. A connected socket with a free send buffer
 * is perpetually writable, so under level-triggered poll() an always-requested POLLOUT makes poll()
 * return immediately on every tick -- a busy-spin that dominated 2 GiB download profiles (#1203).
 * The posix socket withdraws WRITABLE interest whenever its write queue is empty and restores it
 * when a send leaves data queued (EAGAIN), which is exactly the edge-triggered contract epoll/kqueue
 * get for free. Runs on the event-loop thread (the public wrapper asserts this), so mutating the
 * canonical subscription is race-free against s_build_poll_set(). */
static int s_update_io_event_subscription(struct aws_event_loop *event_loop, struct aws_io_handle *handle, int events) {
    (void)event_loop;
    struct poll_event_data *event_data = handle->additional_data;
    if (event_data == NULL || !event_data->is_subscribed) {
        /* Not currently subscribed (e.g. torn down mid-flight); nothing to update. */
        return AWS_OP_SUCCESS;
    }
    event_data->events = events;
    return AWS_OP_SUCCESS;
}

static bool s_is_on_callers_thread(struct aws_event_loop *event_loop) {
    struct poll_loop *poll_loop = event_loop->impl_data;

    aws_thread_id_t *thread_id = aws_atomic_load_ptr(&poll_loop->running_thread_id);
    return thread_id && aws_thread_thread_id_equal(*thread_id, aws_thread_current_thread_id());
}

/* Event handler for the cross-thread wakeup pipe. Treated like any other subscribed fd. */
static void s_on_tasks_to_schedule(
    struct aws_event_loop *event_loop,
    struct aws_io_handle *handle,
    int events,
    void *user_data) {

    (void)handle;
    (void)user_data;

    AWS_LOGF_TRACE(AWS_LS_IO_EVENT_LOOP, "id=%p: notified of cross-thread tasks to schedule", (void *)event_loop);
    struct poll_loop *poll_loop = event_loop->impl_data;
    if (events & AWS_IO_EVENT_TYPE_READABLE) {
        poll_loop->should_process_task_pre_queue = true;
    }
}

static void s_process_task_pre_queue(struct aws_event_loop *event_loop) {
    struct poll_loop *poll_loop = event_loop->impl_data;

    if (!poll_loop->should_process_task_pre_queue) {
        return;
    }

    AWS_LOGF_TRACE(AWS_LS_IO_EVENT_LOOP, "id=%p: processing cross-thread tasks", (void *)event_loop);
    poll_loop->should_process_task_pre_queue = false;

    struct aws_linked_list task_pre_queue;
    aws_linked_list_init(&task_pre_queue);

    uint64_t count_ignore = 0;

    aws_mutex_lock(&poll_loop->task_pre_queue_mutex);

    /* drain the pipe. */
    while (read(poll_loop->read_task_handle.data.fd, &count_ignore, sizeof(count_ignore)) > -1) {
    }

    aws_linked_list_swap_contents(&poll_loop->task_pre_queue, &task_pre_queue);

    aws_mutex_unlock(&poll_loop->task_pre_queue_mutex);

    while (!aws_linked_list_empty(&task_pre_queue)) {
        struct aws_linked_list_node *node = aws_linked_list_pop_front(&task_pre_queue);
        struct aws_task *task = AWS_CONTAINER_OF(node, struct aws_task, node);
        AWS_LOGF_TRACE(
            AWS_LS_IO_EVENT_LOOP,
            "id=%p: task %s %p pulled to event-loop, scheduling now.",
            (void *)event_loop,
            task->type_tag,
            (void *)task);
        if (task->timestamp == 0) {
            aws_task_scheduler_schedule_now(&poll_loop->scheduler, task);
        } else {
            aws_task_scheduler_schedule_future(&poll_loop->scheduler, task, task->timestamp);
        }
    }
}

/* Rebuild the contiguous pollfd[] buffer and the matching snapshot of event_data pointers
 * from the canonical subscription set. Both scratch lists are cleared and refilled in lockstep
 * so pollfds[i] always corresponds to snapshot[i]. */
static int s_build_poll_set(struct poll_loop *poll_loop) {
    aws_array_list_clear(&poll_loop->pollfds);
    aws_array_list_clear(&poll_loop->snapshot);

    size_t count = aws_array_list_length(&poll_loop->subscriptions);
    for (size_t i = 0; i < count; ++i) {
        struct poll_event_data *ed = NULL;
        aws_array_list_get_at(&poll_loop->subscriptions, &ed, i);

        short req = 0;
        if (ed->events & AWS_IO_EVENT_TYPE_READABLE) {
            req |= POLLIN;
        }
        if (ed->events & AWS_IO_EVENT_TYPE_WRITABLE) {
            req |= POLLOUT;
        }
        /* POLLERR / POLLHUP / POLLNVAL are output-only: they are always reported in revents
         * and ignored in events, so there is no need (and no way) to request them. */

        struct pollfd pfd = {
            .fd = ed->handle->data.fd,
            .events = req,
            .revents = 0,
        };
        if (aws_array_list_push_back(&poll_loop->pollfds, &pfd)) {
            return AWS_OP_ERR;
        }
        if (aws_array_list_push_back(&poll_loop->snapshot, &ed)) {
            return AWS_OP_ERR;
        }
    }
    return AWS_OP_SUCCESS;
}

/**
 * This just calls poll().
 *
 * Broken out into its own function so a stacktrace makes it obvious this thread is parked in
 * poll() waiting for events on purpose, not deadlocked.
 */
AWS_NO_INLINE
static int aws_event_loop_listen_for_io_events(struct pollfd *pollfds, nfds_t nfds, int timeout) {
    return poll(pollfds, nfds, timeout);
}

static void s_aws_poll_cleanup_aws_lc_thread_local_state(void *user_data) {
    (void)user_data;
    aws_cal_thread_clean_up();
}

static void aws_event_loop_thread(void *args) {
    struct aws_event_loop *event_loop = args;
    AWS_LOGF_INFO(AWS_LS_IO_EVENT_LOOP, "id=%p: main loop started", (void *)event_loop);
    struct poll_loop *poll_loop = event_loop->impl_data;

    /* set thread id to the thread of the event loop */
    aws_atomic_store_ptr(&poll_loop->running_thread_id, &poll_loop->thread_created_on.thread_id);

    int err = s_subscribe_to_io_events(
        event_loop, &poll_loop->read_task_handle, AWS_IO_EVENT_TYPE_READABLE, s_on_tasks_to_schedule, NULL);
    if (err) {
        return;
    }

    aws_thread_current_at_exit(s_aws_poll_cleanup_aws_lc_thread_local_state, NULL);

    int timeout = DEFAULT_TIMEOUT;

    AWS_LOGF_INFO(AWS_LS_IO_EVENT_LOOP, "id=%p: default timeout %d ms", (void *)event_loop, timeout);

    /*
     * until stop is called,
     * rebuild the pollfd set, call poll() (level-triggered, so partially-consumed readiness is
     * simply re-reported next tick), process all ready descriptors, run all scheduled tasks,
     * process queued subscription cleanups.
     */
    while (poll_loop->should_continue) {
        if (s_build_poll_set(poll_loop)) {
            AWS_LOGF_FATAL(AWS_LS_IO_EVENT_LOOP, "id=%p: failed to build poll set; exiting loop.", (void *)event_loop);
            break;
        }

        struct pollfd *pollfds = NULL;
        nfds_t nfds = (nfds_t)aws_array_list_length(&poll_loop->pollfds);
        if (nfds > 0) {
            aws_array_list_get_at_ptr(&poll_loop->pollfds, (void **)&pollfds, 0);
        }

        AWS_LOGF_TRACE(
            AWS_LS_IO_EVENT_LOOP, "id=%p: waiting for a maximum of %d ms on %d fds", (void *)event_loop, timeout, (int)nfds);
        int event_count = aws_event_loop_listen_for_io_events(pollfds, nfds, timeout);
        aws_event_loop_register_tick_start(event_loop);

        if (event_count < 0) {
            int errno_value = errno;
            if (errno_value == EINTR) {
                aws_event_loop_register_tick_end(event_loop);
                continue;
            }
            AWS_LOGF_ERROR(
                AWS_LS_IO_EVENT_LOOP, "id=%p: poll() failed with errno %d", (void *)event_loop, errno_value);
        }

        AWS_LOGF_TRACE(
            AWS_LS_IO_EVENT_LOOP, "id=%p: wake up with %d events to process.", (void *)event_loop, event_count);

        size_t snapshot_len = aws_array_list_length(&poll_loop->snapshot);
        for (size_t i = 0; i < snapshot_len && event_count > 0; ++i) {
            struct pollfd *pfd = NULL;
            aws_array_list_get_at_ptr(&poll_loop->pollfds, (void **)&pfd, i);
            if (pfd->revents == 0) {
                continue;
            }
            --event_count; /* poll() returned the count of fds with non-zero revents */

            struct poll_event_data *event_data = NULL;
            aws_array_list_get_at(&poll_loop->snapshot, &event_data, i);

            int event_mask = 0;
            if (pfd->revents & POLLIN) {
                event_mask |= AWS_IO_EVENT_TYPE_READABLE;
            }
            if (pfd->revents & POLLOUT) {
                event_mask |= AWS_IO_EVENT_TYPE_WRITABLE;
            }
#ifdef POLLRDHUP
            if (pfd->revents & POLLRDHUP) {
                event_mask |= AWS_IO_EVENT_TYPE_REMOTE_HANG_UP;
            }
#endif
            if (pfd->revents & POLLHUP) {
                event_mask |= AWS_IO_EVENT_TYPE_CLOSED;
            }
            if (pfd->revents & (POLLERR | POLLNVAL)) {
                event_mask |= AWS_IO_EVENT_TYPE_ERROR;
            }

            if (event_data->is_subscribed) {
                AWS_LOGF_TRACE(
                    AWS_LS_IO_EVENT_LOOP,
                    "id=%p: activity on fd %d, invoking handler.",
                    (void *)event_loop,
                    event_data->handle->data.fd);
                event_data->on_event(event_loop, event_data->handle, event_mask, event_data->user_data);
            }
        }

        /* run scheduled tasks */
        s_process_task_pre_queue(event_loop);

        uint64_t now_ns = 0;
        event_loop->clock(&now_ns); /* if clock fails, now_ns stays 0 and timed tasks wait for next tick. */
        AWS_LOGF_TRACE(AWS_LS_IO_EVENT_LOOP, "id=%p: running scheduled tasks.", (void *)event_loop);
        aws_task_scheduler_run_all(&poll_loop->scheduler, now_ns);

        /* set timeout for next poll() call. if clock fails, or scheduler has no tasks, use default. */
        bool use_default_timeout = false;

        if (event_loop->clock(&now_ns)) {
            use_default_timeout = true;
        }

        uint64_t next_run_time_ns;
        if (!aws_task_scheduler_has_tasks(&poll_loop->scheduler, &next_run_time_ns)) {
            use_default_timeout = true;
        }

        if (use_default_timeout) {
            AWS_LOGF_TRACE(
                AWS_LS_IO_EVENT_LOOP, "id=%p: no more scheduled tasks using default timeout.", (void *)event_loop);
            timeout = DEFAULT_TIMEOUT;
        } else {
            uint64_t timeout_ns = (next_run_time_ns > now_ns) ? (next_run_time_ns - now_ns) : 0;
            uint64_t timeout_ms64 = aws_timestamp_convert(timeout_ns, AWS_TIMESTAMP_NANOS, AWS_TIMESTAMP_MILLIS, NULL);
            timeout = timeout_ms64 > INT_MAX ? INT_MAX : (int)timeout_ms64;
            AWS_LOGF_TRACE(
                AWS_LS_IO_EVENT_LOOP,
                "id=%p: detected more scheduled tasks with the next occurring in %llu ns, using timeout of %d ms.",
                (void *)event_loop,
                (unsigned long long)timeout_ns,
                timeout);
        }

        aws_event_loop_register_tick_end(event_loop);
    }

    AWS_LOGF_DEBUG(AWS_LS_IO_EVENT_LOOP, "id=%p: exiting main loop", (void *)event_loop);
    s_unsubscribe_from_io_events(event_loop, &poll_loop->read_task_handle);
    /* set thread id back to NULL. This should be updated again in destroy, before tasks are canceled. */
    aws_atomic_store_ptr(&poll_loop->running_thread_id, NULL);
}
