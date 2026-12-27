// Workers and runtime installers do not participate in HTTP authentication.
export function workerEnvironment(env: NodeJS.ProcessEnv = process.env): NodeJS.ProcessEnv {
  return Object.fromEntries(
    Object.entries(env).filter(([key]) => !key.toUpperCase().startsWith('SIMPLE_MEMORY_OAUTH_')),
  );
}
