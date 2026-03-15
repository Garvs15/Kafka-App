const { kafka } = require("./client");
const readline = require("readline");

const rl = readline.createInterface({
  input: process.stdin,
  output: process.stdout,
});

async function init() {
  const producer = kafka.producer();

  console.log("Connecting Producer!...");
  await producer.connect();
  console.log("Producer Connected Successfully!");

  rl.setPrompt("> ");
  rl.prompt();

  rl.on("line", async (line) => {
    const [riderName, location] = line.split(" ");

    if (!riderName || !location) {
      console.log("Usage: riderName location");
      rl.prompt();
      return;
    }

    const partition = location.toLowerCase() === "north" ? 0 : 1;

    await producer.send({
      topic: "rider-updates",
      messages: [
        {
          partition,
          key: "location-update",
          value: JSON.stringify({
            name: riderName,
            loc: location,
          }),
        },
      ],
    });

    console.log("Message sent!");
    rl.prompt();
  });

  rl.on("close", async () => {
    console.log("Disconnecting producer...");
    await producer.disconnect();
  });
}

init();