const server = require('http').createServer();
const io = require('socket.io')(server);

console.log('Started');
var callback = client => {
    console.log('Connected!');
    client.on('test', data => {
        // Send a message back to the server to confirm the message was received
        client.emit('test-received', data);
        console.log(['test', data]);
    });
    client.on('message', data => {
        client.emit('message-received', data);
        console.log(['message', data]);
    });
    client.on('test', function (arg, ack) {
        console.log('Ack received')
        if (ack) {
            ack('woot');
        }
    });

    client.on('binary', data => {
        var bufView = new Uint8Array(data);
        console.log(['binary', 'Yehaa binary payload!']);
        for (elem in bufView) {
            console.log(['binary', elem]);
        }
        client.emit('binary-received', data);
        console.log(['binary', data]);
    });

    client.on('binary', function (arg, ack) {
        console.log(['binary', 'Ack received, answer with binary'])
        if (ack) {
            ack(Buffer.from([1, 2, 3]));
        }
    });

    // This event allows the test framework to arbitrarily close the underlying connection
    client.on('close_transport', data => {
        console.log(['close_transport', 'Request to close transport received'])
        // Close underlying websocket connection
        client.client.conn.close();
    })

    client.emit('message', 'Hello from the message event!');
    client.emit('test', 'Hello from the test event!');
    client.emit(Buffer.from([4, 5, 6]));
    client.emit('test', Buffer.from([1, 2, 3]));
    client.emit('This is the first argument', 'This is the second argument', {
        argCount: 3
    });
    client.emit('on_abc_event', '', {
        abc: 0,
        some_other: 'value',
    });
};
io.on('connection', callback);
io.of('/admin').on('connection', callback);
// Protocol compatibility fixture: namespace middleware, fresh emits, mixed
// arguments and acknowledgements in both directions.
const compat = io.of("/compat");
compat.use((socket, next) => {
    next(socket.handshake.auth.mode === "compat" ? undefined : new Error("compat denied"));
});
compat.on("connection", socket => {
    socket.on("exercise", (value, ack) => {
        ack(value, Buffer.from([9]), { nested: [Buffer.from([8])] });
        socket.timeout(2000).emit("serverRequest", "metadata", Buffer.from([0, 0x1e, 0xff]),
            { nested: [Buffer.alloc(0)] }, (error, ...reply) => {
                let result = "invalid";
                if (error) result = "timeout";
                else if (reply.length === 1 && Buffer.isBuffer(reply[0]) && reply[0].equals(Buffer.from([7]))) result = "binary";
                else if (reply.length === 2 && reply[0] === "yes" && reply[1]?.value === 3) result = "json";
                socket.emit("serverAckResult", result);
            });
    });
    socket.on("requestAttachments", count => {
        socket.emit("attachments", ...Array.from({ length: count }, (_, index) => Buffer.from([index])));
    });
    socket.on("serverDisconnect", () => socket.disconnect());
});

server.listen(4200);
