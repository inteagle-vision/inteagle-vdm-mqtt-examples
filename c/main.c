/* Minimal MQTT 3.1.1 QoS0 receiver and displacement-only protobuf wire decoder.
 */
#include "sqlite3.h"
#include <math.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
typedef SOCKET sock_t;
#define CLOSE closesocket
#else
#include <netdb.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
typedef int sock_t;
#define INVALID_SOCKET (-1)
#define CLOSE close
#endif
#define MAX_PACKET (1024 * 1024)
static volatile sig_atomic_t stop = 0;
static int verbose = 0;
static int arrays = 0;
static void on_signal(int s) {
  (void)s;
  stop = 1;
}
typedef struct {
  const unsigned char *p, *end;
} Buf;
static int varint(Buf *b, uint64_t *v) {
  *v = 0;
  for (int i = 0; i < 10; i++) {
    if (b->p == b->end)
      return 0;
    unsigned c = *b->p++;
    if (i == 9 && c > 1)
      return 0;
    *v |= (uint64_t)(c & 127) << (7 * i);
    if (!(c & 128))
      return 1;
  }
  return 0;
}
static int field(Buf *b, unsigned *f, unsigned *w, Buf *v, uint64_t *n) {
  uint64_t tag, len;
  if (!varint(b, &tag) || !(tag >> 3))
    return 0;
  *f = (unsigned)(tag >> 3);
  *w = tag & 7;
  v->p = v->end = b->p;
  *n = 0;
  if (*w == 0)
    return varint(b, n);
  if (*w == 1)
    len = 8;
  else if (*w == 5)
    len = 4;
  else if (*w == 2) {
    if (!varint(b, &len))
      return 0;
  } else
    return 0;
  if (len > (uint64_t)(b->end - b->p))
    return 0;
  v->p = b->p;
  v->end = b->p + len;
  b->p += len;
  return 1;
}
#define SAMPLES 4096
#define TARGETS 128
typedef struct {
  char id[256];
  float x[3][SAMPLES];
  int len[3];
} Target;
static int floats(Target *t, int d, Buf v, unsigned w) {
  if (w != 2 && w != 5)
    return 0;
  if ((v.end - v.p) % 4)
    return 0;
  while (v.p < v.end) {
    if (t->len[d] >= SAMPLES)
      return 0;
    uint32_t u = (uint32_t)v.p[0] | (uint32_t)v.p[1] << 8 |
                 (uint32_t)v.p[2] << 16 | (uint32_t)v.p[3] << 24;
    float x;
    memcpy(&x, &u, 4);
    if (!isfinite(x))
      return 0;
    t->x[d][t->len[d]++] = x;
    v.p += 4;
  }
  return 1;
}
static int target(Buf b, Target *t) {
  memset(t, 0, sizeof(*t));
  while (b.p < b.end) {
    unsigned f, w;
    Buf v;
    uint64_t n;
    if (!field(&b, &f, &w, &v, &n))
      return 0;
    if (f == 1) {
      size_t z = v.end - v.p;
      if (w != 2 || !z || z >= sizeof(t->id) || memchr(v.p, 0, z))
        return 0;
      memcpy(t->id, v.p, z);
    } else if (f == 3 || f == 4 || f == 9) {
      if (!floats(t, f == 3 ? 0 : f == 4 ? 1 : 2, v, w))
        return 0;
    }
  }
  return t->id[0] != 0;
}
static int save(sqlite3 *db, sqlite3_stmt *st, const char *device,
                unsigned char *p, size_t z) {
  Buf b = {p, p + z}, disp = {0};
  uint64_t version = 0;
  while (b.p < b.end) {
    unsigned f, w;
    Buf v;
    uint64_t n;
    if (!field(&b, &f, &w, &v, &n))
      return -1;
    if (f == 1) {
      if (w != 0)
        return -1;
      version = n;
    }
    if (f == 10) {
      if (w != 2)
        return -1;
      disp = v;
    }
  }
  if (version != 1)
    return -1;
  if (!disp.p)
    return 0;
  Target *ts = calloc(TARGETS, sizeof(Target));
  if (!ts)
    return -1;
  int nt = 0, rows = 0;
  uint64_t hz = 0, start = 0;
  b = disp;
  while (b.p < b.end) {
    unsigned f, w;
    Buf v;
    uint64_t n;
    if (!field(&b, &f, &w, &v, &n))
      goto bad;
    if (f == 1) {
      if (w != 0)
        goto bad;
      hz = n;
    } else if (f == 4) {
      if (w != 0)
        goto bad;
      start = n;
    } else if (f == 2) {
      if (w != 2 || nt == TARGETS || !target(v, &ts[nt++]))
        goto bad;
    }
  }
  if (hz < 1 || hz > 60 || !start || start > INT64_MAX - 1000000 || !nt)
    goto bad;
  for (int k = 0; k < nt; k++) {
    int count = 0;
    for (int d = 0; d < 3; d++) {
      if (ts[k].len[d]) {
        if (count && count != ts[k].len[d])
          goto bad;
        count = ts[k].len[d];
      }
    }
    if (!count)
      goto bad;
  }
  if (sqlite3_exec(db, "BEGIN", 0, 0, 0) != SQLITE_OK)
    goto bad;
  for (int k = 0; k < nt; k++) {
    Target *t = &ts[k];
    int count = 0;
    for (int d = 0; d < 3; d++)
      if (t->len[d] > count)
        count = t->len[d];
    for (int i = 0; i < count; i++) {
      sqlite3_bind_text(st, 1, device, -1, SQLITE_TRANSIENT);
      sqlite3_bind_text(st, 2, t->id, -1, SQLITE_TRANSIENT);
      sqlite3_bind_int64(st, 3, start);
      sqlite3_bind_int(st, 4, i);
      sqlite3_bind_int64(st, 5, start + ((uint64_t)i * 1000 + hz / 2) / hz);
      sqlite3_bind_int(st, 6, (int)hz);
      for (int d = 0; d < 3; d++)
        if (t->len[d])
          sqlite3_bind_double(st, 7 + d,
                              round((double)t->x[d][i] * 1000.0) / 1000.0);
        else
          sqlite3_bind_null(st, 7 + d);
      int rc = sqlite3_step(st);
      sqlite3_reset(st);
      sqlite3_clear_bindings(st);
      if (rc != SQLITE_DONE) {
        sqlite3_exec(db, "ROLLBACK", 0, 0, 0);
        goto bad;
      }
      rows += sqlite3_changes(db);
    }
  }
  if (sqlite3_exec(db, "COMMIT", 0, 0, 0) != SQLITE_OK) {
    sqlite3_exec(db, "ROLLBACK", 0, 0, 0);
    goto bad;
  }
  printf("saved=%d targets=%d hz=%llu first_ms=%llu PB=%zu bytes\n", rows, nt,
         (unsigned long long)hz, (unsigned long long)start, z);
  if (arrays) {
    for (int k = 0; k < nt; k++) {
      Target *t = &ts[k];
      printf("ARRAY first_ms=%llu hz=%llu device=%s target=%s",
             (unsigned long long)start, (unsigned long long)hz, device, t->id);
      const char *names[] = {"dx_mm", "dy_mm", "dz_mm"};
      for (int d = 0; d < 3; d++) {
        printf(" %s=[", names[d]);
        for (int i = 0; i < t->len[d]; i++)
          printf("%s%.3f", i ? ", " : "",
                 round((double)t->x[d][i] * 1000.0) / 1000.0);
        putchar(']');
      }
      putchar('\n');
    }
  }
  if (verbose) {
    for (int k = 0; k < nt; k++) {
      Target *t = &ts[k];
      int samples = 0;
      for (int d = 0; d < 3; d++)
        if (t->len[d] > samples)
          samples = t->len[d];
      for (int i = 0; i < samples; i++) {
        printf("DATA time_ms=%llu device=%s target=%s sample=%d",
               (unsigned long long)(start + ((uint64_t)i * 1000 + hz / 2) / hz),
               device, t->id, i);
        const char *names[] = {"dx_mm", "dy_mm", "dz_mm"};
        for (int d = 0; d < 3; d++) {
          if (t->len[d])
            printf(" %s=%.3f", names[d],
                   round((double)t->x[d][i] * 1000.0) / 1000.0);
          else
            printf(" %s=NULL", names[d]);
        }
        putchar('\n');
      }
    }
  }
  fflush(stdout);
  free(ts);
  return 1;
bad:
  free(ts);
  fprintf(stderr, "Invalid payload or SQLite error: %s\n", sqlite3_errmsg(db));
  return -1;
}
static int io(sock_t s, unsigned char *p, size_t n, int writing) {
  while (n) {
    int r = writing ? send(s, (const char *)p, (int)n, 0)
                    : recv(s, (char *)p, (int)n, 0);
    if (r <= 0)
      return 0;
    p += r;
    n -= r;
  }
  return 1;
}
static int packet(sock_t s, unsigned char type, unsigned char *p, size_t n) {
  unsigned char h[5];
  int k = 1;
  h[0] = type;
  size_t rem = n;
  do {
    h[k] = (unsigned char)(rem % 128);
    rem /= 128;
    if (rem)
      h[k] |= 128;
    k++;
  } while (rem);
  return io(s, h, k, 1) && io(s, p, n, 1);
}
static size_t str(unsigned char *p, const char *s) {
  size_t n = strlen(s);
  p[0] = n >> 8;
  p[1] = n;
  memcpy(p + 2, s, n);
  return n + 2;
}
int main(int argc, char **argv) {
  if (argc < 5) {
    fprintf(stderr,
            "Usage: %s HOST PORT DEVICE_ID DB_FILE "
            "[MAX_DISPLACEMENT_PACKETS] [--verbose] [--arrays]\nOptional env: "
            "MQTT_USERNAME "
            "MQTT_PASSWORD. Plain TCP only.\n",
            argv[0]);
    return 2;
  }
  int limit = 0;
  for (int a = 5; a < argc; a++) {
    if (strcmp(argv[a], "--verbose") == 0)
      verbose = 1;
    else if (strcmp(argv[a], "--arrays") == 0)
      arrays = 1;
    else {
      char *end;
      long value = strtol(argv[a], &end, 10);
      if (!argv[a][0] || *end || value < 0 || value > 2147483647L) {
        fprintf(stderr, "Invalid argument: %s\n", argv[a]);
        return 2;
      }
      limit = (int)value;
    }
  }
  signal(SIGINT, on_signal);
  signal(SIGTERM, on_signal);
#ifndef _WIN32
  signal(SIGPIPE, SIG_IGN);
#else
  WSADATA ws;
  if (WSAStartup(MAKEWORD(2, 2), &ws))
    return 1;
#endif
  const char *user = getenv("MQTT_USERNAME"), *pass = getenv("MQTT_PASSWORD");
  if (strlen(argv[3]) > 128 || (user && strlen(user) > 1024) ||
      (pass && strlen(pass) > 1024) || (pass && !user))
    return 2;
  struct addrinfo hints = {0}, *ai, *a;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_family = AF_UNSPEC;
  if (getaddrinfo(argv[1], argv[2], &hints, &ai))
    return 1;
  sock_t s = INVALID_SOCKET;
  for (a = ai; a; a = a->ai_next) {
    s = socket(a->ai_family, a->ai_socktype, a->ai_protocol);
    if (s == INVALID_SOCKET)
      continue;
    if (connect(s, a->ai_addr, (int)a->ai_addrlen) == 0)
      break;
    CLOSE(s);
    s = INVALID_SOCKET;
  }
  freeaddrinfo(ai);
  if (s == INVALID_SOCKET) {
    fprintf(stderr, "Connection failed\n");
    return 1;
  }
#ifdef _WIN32
  DWORD timeout = 5000;
  setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, (char *)&timeout, sizeof(timeout));
  setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, (char *)&timeout, sizeof(timeout));
#else
  struct timeval timeout = {5, 0};
  setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
  setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
#endif
  sqlite3 *db = 0;
  sqlite3_stmt *st = 0;
  int status = 1;
  if (sqlite3_open(argv[4], &db) != SQLITE_OK)
    goto done;
  sqlite3_busy_timeout(db, 5000);
  if (sqlite3_exec(db,
                   "PRAGMA journal_mode=WAL; CREATE TABLE IF NOT EXISTS "
                   "displacement(device_id TEXT NOT NULL,target_id TEXT NOT "
                   "NULL,batch_start_ms INTEGER NOT NULL,sample_index INTEGER "
                   "NOT NULL,timestamp_ms INTEGER NOT NULL,sample_frequency_hz "
                   "INTEGER NOT NULL,dx_mm REAL,dy_mm REAL,dz_mm REAL,PRIMARY "
                   "KEY(device_id,target_id,batch_start_ms,sample_index));",
                   0, 0, 0) != SQLITE_OK)
    goto done;
  if (sqlite3_prepare_v2(
          db, "INSERT OR IGNORE INTO displacement VALUES(?,?,?,?,?,?,?,?,?)",
          -1, &st, 0) != SQLITE_OK)
    goto done;
  unsigned char buf[4096];
  char id[80], topic[200];
  snprintf(id, sizeof(id), "vdm-c-%llx-%lx", (unsigned long long)time(0),
           (unsigned long)clock());
  snprintf(topic, sizeof(topic), "vdm/%s/telemetry", argv[3]);
  size_t n = str(buf, "MQTT");
  buf[n++] = 4;
  buf[n++] = 2 | (user ? 128 : 0) | (pass ? 64 : 0);
  buf[n++] = 0;
  buf[n++] = 30;
  n += str(buf + n, id);
  if (user)
    n += str(buf + n, user);
  if (pass)
    n += str(buf + n, pass);
  if (!packet(s, 0x10, buf, n))
    goto done;
  int ready = 0, count = 0;
  time_t last = time(0);
  while (!stop) {
    if (time(0) - last >= 10) {
      if (!packet(s, 0xc0, buf, 0))
        break;
      last = time(0);
    }
    fd_set rd;
    FD_ZERO(&rd);
    FD_SET(s, &rd);
    struct timeval wait = {1, 0};
    int sel = select((int)s + 1, &rd, 0, 0, &wait);
    if (sel < 0)
      break;
    if (!sel)
      continue;
    unsigned char h, c;
    size_t len = 0, mul = 1;
    if (!io(s, &h, 1, 0))
      break;
    int k;
    for (k = 0; k < 4; k++) {
      if (!io(s, &c, 1, 0))
        goto done;
      len += (c & 127) * mul;
      if (!(c & 128))
        break;
      mul *= 128;
    }
    if (k == 4 || len > MAX_PACKET)
      break;
    unsigned char *p = malloc(len ? len : 1);
    if (!p)
      break;
    if (!io(s, p, len, 0)) {
      free(p);
      break;
    }
    if (h == 0x20) {
      if (len != 2 || p[1]) {
        fprintf(stderr, "MQTT CONNECT rejected\n");
        free(p);
        break;
      }
      buf[0] = 0;
      buf[1] = 1;
      n = 2 + str(buf + 2, topic);
      buf[n++] = 0;
      if (!packet(s, 0x82, buf, n)) {
        free(p);
        break;
      }
    } else if (h == 0x90) {
      if (len != 3 || p[0] != 0 || p[1] != 1 || p[2] != 0) {
        free(p);
        break;
      }
      ready = 1;
      printf("Subscribed %s\n", topic);
    } else if ((h >> 4) == 3 && ready) {
      if (len < 2 || (h & 6)) {
        free(p);
        break;
      }
      size_t z = ((size_t)p[0] << 8) | p[1];
      if (z > len - 2) {
        free(p);
        break;
      }
      if (z == strlen(topic) && !memcmp(p + 2, topic, z)) {
        int r = save(db, st, argv[3], p + 2 + z, len - 2 - z);
        if (r < 0) {
          free(p);
          break;
        }
        count += r;
        if (limit > 0 && count >= limit) {
          free(p);
          status = 0;
          break;
        }
      }
    }
    free(p);
  }
  if (stop)
    status = 0;
  packet(s, 0xe0, buf, 0);
done:
  if (status && db)
    fprintf(stderr, "Receiver stopped: %s\n", sqlite3_errmsg(db));
  sqlite3_finalize(st);
  if (db)
    sqlite3_close(db);
  CLOSE(s);
  return status;
}
