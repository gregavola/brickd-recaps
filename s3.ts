import {
  ObjectCannedACL,
  PutObjectCommand,
  S3Client,
} from "@aws-sdk/client-s3";

const client = new S3Client({
  region: "us-east-1",
  credentials: {
    accessKeyId: process.env.AWS_CLIENT_ID || "",
    secretAccessKey: process.env.AWS_CLIENT_SECRET || "",
  },
});

export const uploadUserRecaps = ({
  data,
  key,
  isYIB,
}: {
  data: string;
  key: string;
  isYIB: number;
}) =>
  client.send(
    new PutObjectCommand({
      Bucket: isYIB === 1 ? "brickd-yib" : "brickd-user-recaps",
      Key: key,
      Body: data,
      ContentType: "application/json",
      CacheControl: "max-age=2628000",
      ACL: ObjectCannedACL.private,
    }),
  );

export default client;
