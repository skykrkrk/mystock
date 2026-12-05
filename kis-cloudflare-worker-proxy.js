export default {
  async fetch(request) {
    const corsHeaders = {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
      'Access-Control-Allow-Headers': '*',
    };

    if (request.method === 'OPTIONS') {
      return new Response(null, { status: 204, headers: corsHeaders });
    }

    const target = new URL(request.url).searchParams.get('url');
    if (
      !target ||
      (!target.startsWith('https://openapi.koreainvestment.com') &&
        !target.startsWith('https://openapivts.koreainvestment.com'))
    ) {
      return new Response(JSON.stringify({ error: 'Invalid target URL' }), {
        status: 400,
        headers: { ...corsHeaders, 'Content-Type': 'application/json' },
      });
    }

    const fwdHeaders = new Headers();
    for (const [k, v] of request.headers.entries()) {
      const lower = k.toLowerCase();
      if (!['host', 'origin', 'referer', 'content-length', 'cf-connecting-ip', 'cf-ray', 'x-forwarded-for'].includes(lower)) {
        fwdHeaders.set(k, v);
      }
    }

    const res = await fetch(target, {
      method: request.method,
      headers: fwdHeaders,
      body: ['GET', 'HEAD'].includes(request.method) ? undefined : await request.arrayBuffer(),
    });

    const resHeaders = new Headers(res.headers);
    resHeaders.set('Access-Control-Allow-Origin', '*');

    return new Response(res.body, {
      status: res.status,
      headers: resHeaders,
    });
  },
};
