export type CreateReply = {
  code: number;
  msg: string;
  ts?: number;
  transportError?: boolean;
  data?: { requestId?: string; retryOf?: string; phase?: string; replayed?: boolean; pending?: boolean; retryOriginal?: boolean };
};
export type CreatePost = (body: object) => Promise<CreateReply>;

export function newID() {
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), v => v.toString(16).padStart(2, "0")).join("");
}
