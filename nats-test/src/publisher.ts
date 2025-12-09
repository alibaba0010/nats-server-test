import { connect, StringCodec } from 'nats';

console.clear();

const start = async () => {
  try {
    const nc = await connect({ servers: 'nats://localhost:4222' });

    // Create a JetStream manager to create the stream if it doesn't exist
    const jsm = await nc.jetstreamManager();
    const streamName = 'ticketing';
    const subj = 'ticket:created';

    const streams = await jsm.streams.list().next();
    const stream = streams.find((s) => s.config.name === streamName);

    if (!stream) {
      await jsm.streams.add({
        name: streamName,
        subjects: [subj],
      });
      console.log(`Stream ${streamName} created`);
    }

    const js = nc.jetstream();
    const sc = StringCodec();

    console.log('Publisher connected to NATS');

    const data = JSON.stringify({
      id: '123',
      title: 'concert',
      price: 20,
    });

    await js.publish(subj, sc.encode(data));
    console.log('Event published');

    // Handle graceful shutdown
    const close = async () => {
        console.log('Publisher connection closed!');
        await nc.close();
        process.exit();
    };

    process.on('SIGINT', close);
    process.on('SIGTERM', close);

  } catch (err) {
    console.error('Error publishing:', err);
  }
};

start();
