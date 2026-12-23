#ifndef PEERLINE_MOBILE_H
#define PEERLINE_MOBILE_H

typedef struct PeerlineSession PeerlineSession;
typedef void (*PeerlineEventCallback)(void *context, const char *event_json);

PeerlineSession *peerline_session_new(void);
/* Run once on a worker thread. The callback is synchronous; copy its string before returning. */
void peerline_session_run(const PeerlineSession *, const char *request_json,
                          PeerlineEventCallback callback, void *context);
/* May be called concurrently with run, including before run has started. */
void peerline_session_cancel(const PeerlineSession *);
/* Release only after run and all cancel calls have returned. */
void peerline_session_free(PeerlineSession *);

#endif
