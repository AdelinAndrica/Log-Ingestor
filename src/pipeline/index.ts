import socket from "net";
import { performance } from "perf_hooks";
import stream from "stream/promises";
import { writeData } from "./tcpStreams.js";
import { jsonParser, lineSplitter, serializer } from "./transforms.js";

export const pipeline: (socket: socket.Socket) => Promise<void> = async (
  socket: socket.Socket,
) => {
  performance.mark("pipeline_start");
  await stream.pipeline(
    socket,
    lineSplitter(),
    jsonParser,
    serializer,
    writeData,
  );
  performance.mark("pipeline_end");
};
