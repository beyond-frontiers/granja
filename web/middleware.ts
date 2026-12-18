import { NextRequest, NextResponse } from "next/server";

export function middleware(request: NextRequest) {
  const host = request.headers.get("host") ?? "";
  const match = /^(?:127\.0\.0\.1|localhost):([1-9]\d{0,4})$/i.exec(host);
  if (!match || Number(match[1]) > 65535) {
    return new NextResponse("Forbidden", { status: 403 });
  }
  return NextResponse.next();
}

export const config = {
  matcher: ["/api/console/:path*", "/runs/:path*", "/factory", "/learning"]
};
