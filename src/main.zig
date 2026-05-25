const std = @import("std");

const net = std.net;
const Thread = std.Thread;
const Mutex = Thread.Mutex;
const Allocator = std.mem.Allocator;
const ArrayList = std.ArrayList;

const PORT: u16 = 9092;
const MAX_LINE: usize = 4096;

// ─────────────────────────────────────────────────────────────
// Topic
// ─────────────────────────────────────────────────────────────
const Topic = struct {
    name: []const u8,
    subscribers: ArrayList(net.Stream),
    mu: Mutex,
    allocator: Allocator,

    fn init(
        allocator: Allocator,
        name: []const u8,
    ) Topic {
        return .{
            .name = name,
            .subscribers = .{},
            .mu = .{},
            .allocator = allocator,
        };
    }

    fn deinit(self: *Topic) void {
        self.allocator.free(self.name);
        self.subscribers.deinit(self.allocator);
    }

    fn subscribe(
        self: *Topic,
        stream: net.Stream,
    ) !void {
        self.mu.lock();
        defer self.mu.unlock();

        for (self.subscribers.items) |s| {
            if (s.handle == stream.handle) return;
        }

        try self.subscribers.append(
            self.allocator,
            stream,
        );
    }

    fn unsubscribe(
        self: *Topic,
        stream: net.Stream,
    ) void {
        self.mu.lock();
        defer self.mu.unlock();

        for (self.subscribers.items, 0..) |s, i| {
            if (s.handle == stream.handle) {
                _ = self.subscribers.swapRemove(i);
                return;
            }
        }
    }

    fn publish(
        self: *Topic,
        msg: []const u8,
        from_fd: std.posix.fd_t,
    ) void {
        self.mu.lock();
        defer self.mu.unlock();

        for (self.subscribers.items) |sub| {
            if (sub.handle == from_fd) continue;

            var write_buf: [1024]u8 = undefined;
            var writer = sub.writer(&write_buf);

            writer.interface.print(
                "MSG {s}: {s}\n",
                .{ self.name, msg },
            ) catch {};

            writer.interface.flush() catch {};
        }
    }
};

// ─────────────────────────────────────────────────────────────
// Broker
// ─────────────────────────────────────────────────────────────
const Broker = struct {
    topics: std.StringHashMap(*Topic),
    mu: Mutex,
    allocator: Allocator,

    fn init(
        allocator: Allocator,
    ) Broker {
        return .{
            .topics = std.StringHashMap(*Topic).init(allocator),
            .mu = .{},
            .allocator = allocator,
        };
    }

    fn deinit(self: *Broker) void {
        var it = self.topics.valueIterator();

        while (it.next()) |t_ptr| {
            t_ptr.*.deinit();
            self.allocator.destroy(t_ptr.*);
        }

        self.topics.deinit();
    }

    fn getOrCreate(
        self: *Broker,
        name: []const u8,
    ) !*Topic {
        self.mu.lock();
        defer self.mu.unlock();

        if (self.topics.get(name)) |t| {
            return t;
        }

        const owned_name = try self.allocator.dupe(
            u8,
            name,
        );

        errdefer self.allocator.free(owned_name);

        const t = try self.allocator.create(Topic);

        errdefer self.allocator.destroy(t);

        t.* = Topic.init(
            self.allocator,
            owned_name,
        );

        try self.topics.put(
            owned_name,
            t,
        );

        std.log.info(
            "[broker] Created topic '{s}'",
            .{name},
        );

        return t;
    }

    fn unsubscribeAll(
        self: *Broker,
        stream: net.Stream,
    ) void {
        self.mu.lock();
        defer self.mu.unlock();

        var it = self.topics.valueIterator();

        while (it.next()) |t_ptr| {
            t_ptr.*.unsubscribe(stream);
        }
    }

    fn listTopics(
        self: *Broker,
        writer: *std.Io.Writer,
    ) !void {
        self.mu.lock();
        defer self.mu.unlock();

        try writer.print(
            "OK {d} topic(s):\n",
            .{self.topics.count()},
        );

        var it = self.topics.iterator();

        while (it.next()) |entry| {
            const t = entry.value_ptr.*;

            t.mu.lock();
            const count = t.subscribers.items.len;
            t.mu.unlock();

            try writer.print(
                "  {s:<32}  {d} subscriber(s)\n",
                .{
                    entry.key_ptr.*,
                    count,
                },
            );
        }

        try writer.flush();
    }
};

// ─────────────────────────────────────────────────────────────
// Client Thread Args
// ─────────────────────────────────────────────────────────────
const ClientArgs = struct {
    stream: net.Stream,
    broker: *Broker,
    allocator: Allocator,
};

// ─────────────────────────────────────────────────────────────
// Client Handler
// ─────────────────────────────────────────────────────────────
fn handleClient(args: *ClientArgs) void {
    defer args.allocator.destroy(args);

    const stream = args.stream;
    const broker = args.broker;

    defer {
        broker.unsubscribeAll(stream);
        stream.close();

        std.log.info(
            "[broker] Client fd={d} disconnected",
            .{stream.handle},
        );
    }

    // Writer
    var write_buf: [4096]u8 = undefined;
    var writer = stream.writer(&write_buf);

    const w = &writer.interface;

    w.writeAll(
        "OK MiniKaf v0.1 (Zig)\n" ++
            "Commands:\n" ++
            "  PUBLISH <topic> <message>\n" ++
            "  SUBSCRIBE <topic>\n" ++
            "  UNSUBSCRIBE <topic>\n" ++
            "  LIST\n" ++
            "  QUIT\n",
    ) catch return;

    w.flush() catch return;

    var read_buf: [MAX_LINE]u8 = undefined;

    while (true) {
        const n = stream.read(&read_buf) catch break;

        if (n == 0) break;

        const raw = read_buf[0..n];

        var lines = std.mem.splitScalar(
            u8,
            raw,
            '\n',
        );

        while (lines.next()) |line_raw| {
            const cmd = std.mem.trimRight(
                u8,
                line_raw,
                "\r ",
            );

            if (cmd.len == 0) continue;

            // ─────────────────────────────────────
            // PUBLISH
            // ─────────────────────────────────────
            if (std.mem.startsWith(
                u8,
                cmd,
                "PUBLISH ",
            )) {
                const rest = cmd["PUBLISH ".len..];

                const sep = std.mem.indexOfScalar(
                    u8,
                    rest,
                    ' ',
                ) orelse {
                    w.writeAll(
                        "ERR Usage: PUBLISH <topic> <message>\n",
                    ) catch break;

                    w.flush() catch break;
                    continue;
                };

                const topic_name = rest[0..sep];
                const message = rest[sep + 1 ..];

                const topic = broker.getOrCreate(
                    topic_name,
                ) catch {
                    w.writeAll(
                        "ERR Server out of memory\n",
                    ) catch break;

                    w.flush() catch break;
                    continue;
                };

                topic.publish(
                    message,
                    stream.handle,
                );

                w.writeAll("OK\n") catch break;
                w.flush() catch break;

                // ─────────────────────────────────────
                // SUBSCRIBE
                // ─────────────────────────────────────
            } else if (std.mem.startsWith(
                u8,
                cmd,
                "SUBSCRIBE ",
            )) {
                const topic_name =
                    cmd["SUBSCRIBE ".len..];

                const topic = broker.getOrCreate(
                    topic_name,
                ) catch {
                    w.writeAll(
                        "ERR Server out of memory\n",
                    ) catch break;

                    w.flush() catch break;
                    continue;
                };

                topic.subscribe(stream) catch {
                    w.writeAll(
                        "ERR Subscribe failed\n",
                    ) catch break;

                    w.flush() catch break;
                    continue;
                };

                w.print(
                    "OK Subscribed to '{s}'\n",
                    .{topic_name},
                ) catch break;

                w.flush() catch break;

                // ─────────────────────────────────────
                // UNSUBSCRIBE
                // ─────────────────────────────────────
            } else if (std.mem.startsWith(
                u8,
                cmd,
                "UNSUBSCRIBE ",
            )) {
                const topic_name =
                    cmd["UNSUBSCRIBE ".len..];

                broker.mu.lock();
                const maybe_topic =
                    broker.topics.get(topic_name);
                broker.mu.unlock();

                if (maybe_topic) |t| {
                    t.unsubscribe(stream);
                }

                w.print(
                    "OK Unsubscribed from '{s}'\n",
                    .{topic_name},
                ) catch break;

                w.flush() catch break;

                // ─────────────────────────────────────
                // LIST
                // ─────────────────────────────────────
            } else if (std.mem.eql(
                u8,
                cmd,
                "LIST",
            )) {
                broker.listTopics(w) catch break;

                // ─────────────────────────────────────
                // QUIT
                // ─────────────────────────────────────
            } else if (std.mem.eql(
                u8,
                cmd,
                "QUIT",
            )) {
                w.writeAll(
                    "OK Bye\n",
                ) catch {};

                w.flush() catch {};

                return;
            } else {
                w.writeAll(
                    "ERR Unknown command\n",
                ) catch break;

                w.flush() catch break;
            }
        }
    }
}

// ─────────────────────────────────────────────────────────────
// main
// ─────────────────────────────────────────────────────────────
pub fn main() !void {
    var gpa = std.heap.GeneralPurposeAllocator(
        .{},
    ){};

    defer {
        const status = gpa.deinit();

        if (status == .leak) {
            std.log.err(
                "Memory leak detected!",
                .{},
            );
        }
    }

    const allocator = gpa.allocator();

    var broker = Broker.init(
        allocator,
    );

    defer broker.deinit();

    const addr = try net.Address.resolveIp(
        "0.0.0.0",
        PORT,
    );

    var server = try addr.listen(.{
        .reuse_address = true,
    });

    defer server.deinit();

    std.log.info(
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━",
        .{},
    );

    std.log.info(
        " MiniKaf broker → port {d}",
        .{PORT},
    );

    std.log.info(
        " nc localhost {d}",
        .{PORT},
    );

    std.log.info(
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━",
        .{},
    );

    while (true) {
        const conn = try server.accept();

        std.log.info(
            "[broker] New client fd={d}",
            .{conn.stream.handle},
        );

        const args = try allocator.create(
            ClientArgs,
        );

        args.* = .{
            .stream = conn.stream,
            .broker = &broker,
            .allocator = allocator,
        };

        const thread = Thread.spawn(
            .{},
            handleClient,
            .{args},
        ) catch |err| {
            std.log.err(
                "Failed to spawn thread: {}",
                .{err},
            );

            allocator.destroy(args);
            conn.stream.close();

            continue;
        };

        thread.detach();
    }
}
