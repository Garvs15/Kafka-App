const { kafka } = require("./client");

async function init() {
    const admin = kafka.admin();
    console.log("Admin Connecting: " + admin);
    admin.connect();
    console.log("Admin Connecting Is Successful...");

    console.log('Creating Topic [rider-updates]');
    await admin.createTopics({
        topics: [{
            topic: 'rider-updates',
            numPartitions: 2, 
            replicationFactor: 1,  // basically means 0 or 1
        }],
    });
    console.log("Topic Created Success [rider-updates]");

    console.log("Disconnecting the Admin...");
    await admin.disconnect();
}

init();

