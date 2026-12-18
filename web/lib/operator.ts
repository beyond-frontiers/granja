import "server-only";

const headers = { "Cache-Control": "no-store" };

export async function operatorRead(path: string) {
  const token = process.env.GRANJA_OPERATOR_TOKEN;
  if (!token) return new Response(null, { status: 401, headers });

  try {
    const response = await fetch(`http://127.0.0.1:3000/api/operator/v1/${path}`, {
      headers: { Authorization: `Bearer ${token}` },
      cache: "no-store",
      redirect: "error",
      signal: AbortSignal.timeout(5_000)
    });
    if (response.status === 200) {
      return Response.json(await response.json(), { headers });
    }
    if (response.status === 401 || response.status === 404) {
      return new Response(null, { status: response.status, headers });
    }
  } catch {
    // Do not return upstream errors or request details to the browser.
  }
  return new Response(null, { status: 503, headers });
}
