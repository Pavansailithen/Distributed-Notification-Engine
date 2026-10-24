Why my API returned 429 after the fifth request, and what the response should have told the client



Symptom

A client posting to /v1/notifications gets 202 Accepted for the first few calls, then 429 Too Many Requests on every call after that.



How I reproduced it

I sent 8 POST requests in a row as one user, each with a unique idempotency key:



1 -> 202

2 -> 202

3 -> 202

4 -> 202

5 -> 202

6 -> 429

7 -> 429

8 -> 429



A ninth request sent right after also returned 429:



HTTP/1.1 429 Too Many Requests

content-type: application/json



{"detail":"Rate limit exceeded. Please try again later."}



The server log showed the same pattern: five 202 lines, then 429 lines.



What I ruled out



The idempotency keys were all unique, so this is not duplicate detection.

The server logged every request, so it is not a network or gateway problem.

The server answered immediately with a clear 429 instead of hanging, so it is not a timeout.



Root cause

The app allows 5 requests per user per 60 seconds, tracked in Redis with a Lua script. The sixth request inside the window is rejected. The limiter is working as designed.



The gap

The response has no Retry-After header, and the message only says “try again later.” A client can’t tell whether to wait 1 second or 1 minute, so it guesses and retries too fast.



Fix



Client side: use exponential backoff with a short random delay, and stop after a few retries.

Server side: return a Retry-After header with the seconds until the window frees up.



Verification

After the 60-second window passed, I sent one more request and got 202 Accepted, so the limit resets as expected.



What I’d tell the customer

“Your requests were limited because more than 5 were sent within a minute. The first five were accepted. The rest were not, so please resend them after a short wait, spaced out. If you need higher volume, tell us your expected requests per minute and we’ll review the limit.”

