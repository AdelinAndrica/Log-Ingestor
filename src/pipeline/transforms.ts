import { performance } from "perf_hooks";
import stream from "stream";

export let ingestedLines = 0;

performance.mark("split_start");
const split = (data: String | String[]) => {
  if (typeof data === "string") {
    return data.split("\n").filter((line: string) => line.trim() !== "");
  } else if (Array.isArray(data)) {
    return data.flatMap((item) =>
      item.split("\n").filter((line: string) => line.trim() !== ""),
    );
  } else {
    throw new Error("Invalid input type for split function");
  }
};
performance.mark("split_end");

performance.mark("lineSplitter_start");

const lineSplitterV2 = () => {
  let leftover = "";

  return new stream.Transform({
    readableObjectMode: true,
    transform(chunk, encoding, callback) {
      const data = leftover + chunk.toString();
      const lines = split(data);

      if (data.endsWith("\n")) {
        leftover = "";
      } else {
        leftover = lines.pop() || "";
      }
      ingestedLines += lines.length;
      lines.forEach((line: string) => this.push(line));

      callback();
    },
    flush(callback) {
      if (leftover) {
        this.push(leftover);
      }
      callback();
    },
    highWaterMark: 20 * 1024,
  });
};
performance.mark("lineSplitter_end");

performance.mark("jsonParser_start");
const jsonParser = new stream.Transform({
  readableObjectMode: true,
  transform(line, encoding, callback) {
    try {
      const obj = JSON.parse(line.toString());
      this.push(obj);
      callback();
    } catch (err) {
      console.error(`Failed to parse JSON: ${line.toString()}`, err);

      callback();
    }
  },
  highWaterMark: 20 * 1024,
});
performance.mark("jsonParser_end");

performance.mark("serializer_start");
const serializer = new stream.Transform({
  writableObjectMode: true,
  transform(obj, encoding, callback) {
    const line = JSON.stringify(obj) + "\n";
    this.push(line);
    callback();
  },
  highWaterMark: 20 * 1024,
});
performance.mark("serializer_end");

export { jsonParser, lineSplitterV2 as lineSplitter, serializer };
