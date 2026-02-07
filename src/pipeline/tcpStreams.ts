import fs from "node:fs";
import stream from "stream";

export let backpressureCounter = 0;

const fileStream = fs.createWriteStream("output.ndjson", {
  flags: "a",
}); // Append mode

performance.mark("writeData_start");
const writeData: stream.Writable = new stream.Writable({
  highWaterMark: 64 * 1024, // 64KB buffer size
  objectMode: true,
  write(chunk, encoding, callback) {
    const status = fileStream.write(chunk);
    if (!status) {
      backpressureCounter++;
      fileStream.once("drain", () => {
        callback();
      });
    } else {
      callback();
    }
  },
});
performance.mark("writeData_end");

export { writeData };
