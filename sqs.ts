import { SQSClient } from "@aws-sdk/client-sqs";

export const USER_RECAP_BATCH_SIZE = 100;
export const USER_RECAP_QUEUE_URL =
  "https://sqs.us-east-1.amazonaws.com/726013842547/brickd-user-recaps";

const client = new SQSClient({
  region: "us-east-1",
  credentials: {
    accessKeyId: process.env.AWS_CLIENT_ID || "",
    secretAccessKey: process.env.AWS_CLIENT_SECRET || "",
  },
});

export default client;
