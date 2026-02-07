import http from "http";
import net, { Socket } from "net";
import { memoryUsage } from "process";
import { pipeline } from "./pipeline/index.js";
import { backpressureCounter } from "./pipeline/tcpStreams.js";
import { ingestedLines } from "./pipeline/transforms.js";
const port = 3000;

const requestHandler: (socket: Socket) => Promise<void> = async (socket) => {
  console.log("New client connected");
  socket.setNoDelay(true); // Disable Nagle's algorithm for low-latency communication
  try {
    await pipeline(socket);
    console.log(
      "Backpressure occurrences during connection:",
      backpressureCounter,
    );
  } catch (error) {
    console.error("Error in pipeline:", error);
    socket.destroy();
  }

  socket.on("end", () => {
    console.log("Client disconnected");
  });
};

const server = net.createServer(
  {
    highWaterMark: 128 * 1024, // 128KB buffer size for incoming data
  },
  requestHandler,
);

server.listen(port, () => {
  console.log(`Server is listening on ${port}`);
});

// Http server for health checks

const httpServer = http.createServer((req, res) => {
  switch (req.url) {
    case "/health":
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ status: "ok" }));
      break;
    case "/metrics":
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(
        JSON.stringify({
          backpressureOccurrences: backpressureCounter,
          metrics: {
            memoryUsage: memoryUsage(),
            lines_ingested_total: ingestedLines,
            pipeline: {
              split: {
                start:
                  performance.getEntriesByName("split_start")[0]?.startTime,
                end: performance.getEntriesByName("split_end")[0]?.startTime,
                measure:
                  performance.getEntriesByName("split_end")[0]?.startTime -
                  performance.getEntriesByName("split_start")[0]?.startTime,
              },
              lineSplitter: {
                start:
                  performance.getEntriesByName("lineSplitter_start")[0]
                    ?.startTime,
                end: performance.getEntriesByName("lineSplitter_end")[0]
                  ?.startTime,
                measure:
                  performance.getEntriesByName("lineSplitter_end")[0]
                    ?.startTime -
                  performance.getEntriesByName("lineSplitter_start")[0]
                    ?.startTime,
              },
              jsonParser: {
                start:
                  performance.getEntriesByName("jsonParser_start")[0]
                    ?.startTime,
                end: performance.getEntriesByName("jsonParser_end")[0]
                  ?.startTime,
                measure:
                  performance.getEntriesByName("jsonParser_end")[0]?.startTime -
                  performance.getEntriesByName("jsonParser_start")[0]
                    ?.startTime,
              },
              serializer: {
                start:
                  performance.getEntriesByName("serializer_start")[0]
                    ?.startTime,
                end: performance.getEntriesByName("serializer_end")[0]
                  ?.startTime,
                measure:
                  performance.getEntriesByName("serializer_end")[0]?.startTime -
                  performance.getEntriesByName("serializer_start")[0]
                    ?.startTime,
              },
              writeData: {
                start:
                  performance.getEntriesByName("writeData_start")[0]?.startTime,
                end: performance.getEntriesByName("writeData_end")[0]
                  ?.startTime,
                measure:
                  performance.getEntriesByName("writeData_end")[0]?.startTime -
                  performance.getEntriesByName("writeData_start")[0]?.startTime,
              },
            },
          },
        }),
      );
      break;
    default:
      res.writeHead(404, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: "Not found" }));
  }
});

httpServer.listen(3001, () => {
  console.log("HTTP server is listening on port 3001");
});
