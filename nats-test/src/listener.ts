import { connect, StringCodec, consumerOpts } from 'nats';
import { randomBytes } from 'crypto';

console.clear();

const start = async () => {
  try {
    const nc = await connect({ servers: 'nats://localhost:4222' });
    console.log('Listener connected to NATS');

    const js = nc.jetstream();
    const sc = StringCodec();

    // Ensure the stream exists (optional if guaranteed by publisher, but good for robust tests)
    const jsm = await nc.jetstreamManager();
    const streamName = 'ticketing';
    const subj = 'ticket:created';
    
    try {
        await jsm.streams.info(streamName);
    } catch {
       await jsm.streams.add({
        name: streamName,
        subjects: [subj],
      });
      console.log(`Stream ${streamName} created by listener`);
    }

    const options = consumerOpts();
    options.durable('accounting-service');
    options.manualAck();
    options.ackExplicit();
    options.deliverAll();
    options.ackWait(5000);
    options.queue('queue-group-name');
    options.deliverTo('notify.accounting.service');
    
    // subscribe to the stream
    const sub = await js.subscribe(subj, options);

    (async () => {
      for await (const msg of sub) {
        const data = sc.decode(msg.data);
        console.log(`Received event #${msg.seq}, with data: ${data}`);
        msg.ack();
      }
    })();
    
    console.log('Listening for messages...');

    const close = async () => {
      console.log('NATS connection closed!');
      await nc.close();
      process.exit();
    };

    process.on('SIGINT', close);
    process.on('SIGTERM', close);
  } catch (err) {
    console.error(err);
  }
};

start();
