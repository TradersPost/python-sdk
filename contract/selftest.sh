#!/bin/sh
# Probes every OAuth rule of server.js against a running mock and exits 1 on a failure. Needs curl.
# Usage: node sdks/contract/server.js 8089 &   then   sh sdks/contract/selftest.sh http://127.0.0.1:8089
B=$1
fail=0
curl -s "$B/__reset" >/dev/null
chk(){ # name expected-substring actual
  case "$3" in *"$2"*) echo "ok   $1";; *) echo "FAIL $1: wanted [$2] got [$3]"; fail=1;; esac; }
tok(){ curl -s -i -X POST "$B/oauth/token" -H 'Content-Type: application/x-www-form-urlencoded' "$@"; }
V=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
chk "basic a%zz -> invalid_client" '"error":"invalid_client"' "$(tok -H "Authorization: Basic $(printf 'a%%zz:b'|base64)" -d grant_type=refresh_token -d refresh_token=contract-refresh)"
chk "basic bad base64 -> invalid_client 401" 'HTTP/1.1 401' "$(tok -H 'Authorization: Basic !!!' -d grant_type=refresh_token)"
chk "basic + is space" '"access_token"' "$(tok -H "Authorization: Basic $(printf 'contract-confidential:contract-secret'|base64)" -d grant_type=refresh_token -d refresh_token=contract-refresh)"
chk "basic secret with + decoded" 'invalid_client' "$(tok -H "Authorization: Basic $(printf 'contract-confidential:contract+secret'|base64)" -d grant_type=refresh_token -d refresh_token=contract-refresh)"
chk "basic WWW-Authenticate charset" 'charset="UTF-8"' "$(tok -H "Authorization: Basic $(printf 'contract-confidential:x'|base64)" -d grant_type=refresh_token -d refresh_token=contract-refresh)"
chk "public + secret -> invalid_client" 'invalid_client' "$(tok -d grant_type=refresh_token -d client_id=contract-public -d client_secret=x -d refresh_token=contract-refresh)"
chk "basic + other body client_id -> invalid_request" 'invalid_request' "$(tok -H "Authorization: Basic $(printf 'contract-confidential:contract-secret'|base64)" -d client_id=other -d grant_type=refresh_token -d refresh_token=contract-refresh)"
chk "missing code -> invalid_request" 'invalid_request' "$(tok -d grant_type=authorization_code -d client_id=contract-public -d redirect_uri=x://y.z/a -d code_verifier=$V)"
chk "missing refresh_token -> invalid_request" 'invalid_request' "$(tok -d grant_type=refresh_token -d client_id=contract-public)"
chk "missing verifier -> invalid_request" 'invalid_request' "$(tok -d grant_type=authorization_code -d client_id=contract-public -d code=contract-code -d redirect_uri=x)"
chk "malformed verifier -> invalid_grant" 'invalid_grant' "$(tok -d grant_type=authorization_code -d client_id=contract-public -d code=contract-code -d redirect_uri=x -d code_verifier=short)"
chk "good code" '"access_token":"contract-access-1"' "$(tok -d grant_type=authorization_code -d client_id=contract-public -d code=contract-code -d redirect_uri=x -d code_verifier=$V)"
chk "success Cache-Control" 'Cache-Control: no-store' "$(tok -d grant_type=authorization_code -d client_id=contract-public -d code=contract-code -d redirect_uri=x -d code_verifier=$V)"
chk "success Pragma" 'Pragma: no-cache' "$(tok -d grant_type=authorization_code -d client_id=contract-public -d code=contract-code -d redirect_uri=x -d code_verifier=$V)"
chk "resource with slash" 'access_token' "$(tok -d grant_type=refresh_token -d client_id=contract-public -d refresh_token=contract-refresh --data-urlencode resource=https://api.traderspost.io/)"
chk "resource without slash" 'access_token' "$(tok -d grant_type=refresh_token -d client_id=contract-public -d refresh_token=contract-refresh --data-urlencode resource=https://api.traderspost.io)"
chk "resource other" 'invalid_target' "$(tok -d grant_type=refresh_token -d client_id=contract-public -d refresh_token=contract-refresh --data-urlencode resource=https://evil.example/)"
chk "scope too wide keeps refresh" 'invalid_scope' "$(tok -d grant_type=refresh_token -d client_id=contract-public -d refresh_token=contract-rot-st.0 --data-urlencode 'scope=write:trading:live')"
chk "rot still good after bad scope" 'contract-rot-st.1' "$(tok -d grant_type=refresh_token -d client_id=contract-public -d refresh_token=contract-rot-st.0)"
chk "no grant_type" 'invalid_request' "$(tok -d client_id=x)"
reg(){ curl -s -i -X POST "$B/oauth/register" -H 'Content-Type: application/json' -d "$1"; }
chk "register null" 'invalid_client_metadata' "$(reg null)"
chk "register 5" 'invalid_client_metadata' "$(reg 5)"
chk "register []" 'invalid_redirect_uri' "$(reg '[]')"
chk "register https ok" '201' "$(reg '{"redirect_uris":["https://a.example/cb"]}')"
chk "register Cache-Control" 'Cache-Control: no-store' "$(reg '{"redirect_uris":["https://a.example/cb"]}')"
chk "register loopback http ok" '201' "$(reg '{"redirect_uris":["http://127.0.0.1:8080/cb","http://[::1]/cb","http://localhost/cb"]}')"
chk "register custom scheme ok" '201' "$(reg '{"redirect_uris":["com.example.app:/cb"]}')"
chk "register http remote" 'invalid_redirect_uri' "$(reg '{"redirect_uris":["http://a.example/cb"]}')"
chk "register javascript" 'invalid_redirect_uri' "$(reg '{"redirect_uris":["javascript://x/a"]}')"
chk "register fragment" 'invalid_redirect_uri' "$(reg '{"redirect_uris":["https://a.example/cb#x"]}')"
chk "register userinfo" 'invalid_redirect_uri' "$(reg '{"redirect_uris":["https://u:p@a.example/cb"]}')"
chk "register mailto" 'invalid_redirect_uri' "$(reg '{"redirect_uris":["mailto:a@b.c"]}')"
chk "register no-dot scheme" 'invalid_redirect_uri' "$(reg '{"redirect_uris":["myapp:/cb"]}')"
chk "register .localhost http" 'invalid_redirect_uri' "$(reg '{"redirect_uris":["http://x.localhost/cb"]}')"
chk "register name 100 ok" '201' "$(reg "{\"redirect_uris\":[\"https://a.example/cb\"],\"client_name\":\"$(printf 'a%.0s' $(seq 100))\"}")"
chk "register name 101" 'invalid_client_metadata' "$(reg "{\"redirect_uris\":[\"https://a.example/cb\"],\"client_name\":\"$(printf 'a%.0s' $(seq 101))\"}")"
chk "register 21 uris" 'invalid_redirect_uri' "$(reg "{\"redirect_uris\":[$(printf '"https://a.example/%s",' $(seq 21) | sed 's/,$//')]}")"
chk "register bad method" 'invalid_client_metadata' "$(reg '{"redirect_uris":["https://a.example/cb"],"token_endpoint_auth_method":"client_secret_basic"}')"
chk "register wrong content type" 'invalid_client_metadata' "$(curl -s -X POST "$B/oauth/register" -H 'Content-Type: text/plain' -d '{}')"
chk "still alive" 'issuer' "$(curl -s "$B/.well-known/oauth-authorization-server")"
exit $fail
