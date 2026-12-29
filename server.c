#define _DEFAULT_SOURCE 
#include "server.h" 
#include <limits.h> 
#include <signal.h> 
#include <stdint.h> 

#ifdef DEBUG 
#define DBG(...) fprintf(stderr, __VA_ARGS__)
#else
#define DBG(...) ((void)0)
#endif

/* only state, registration, and locks will be reset to READY in
   CLOSE_TRANSFER, release_update, cleanup_transfer
 */


// release transfer locks and registration, resets state to READY
#define CLOSE_TRANSFER(sender)                                        \
    do {                                                              \
        record_owner[(sender)->account_index] = -1;                   \
        record_owner[(sender)->target_index] = -1;                    \
        receiver_fd[(sender)->target_index] = -1;                     \
        requestP[(sender)->peer_fd].state = READY;                    \
        (sender)->state = READY;                                      \
        int ret1 = set_record_lock((sender)->account_index, F_UNLCK); \
        int ret2 = set_record_lock((sender)->target_index, F_UNLCK);  \
        if (ret1 < 0 || ret2 < 0) {                                   \
          return false;                                               \
        }                                                             \
       } while (0)


/*
 * Implement four TODOs in order:
 *   1. READY commands, complete response writes, update/add/close sessions
 *   2. Nonblocking fcntl record locks and local ownership
 *   3. select multiplexing, fragmented input and batched commands
 *   4. Confirmed two-client transfer and immediate lock failure
 * Socket setup, parsers, record I/O and input buffers are supplied.
 */

static const char *welcome_banner =
    "================================\n"
    " Welcome to CSIE Ledger System \n"
    "================================\n";
static const char *ready_prompt = "Please enter your command: ";
static const char *update_prompt =
    "Please enter add <delta> or close: ";

static const char *receive_prompt = "Waiting for transfer; enter cancel or exit: ";
static const char *transfer_prompt = "Waiting for receiver; enter cancel or exit: ";
static const char *accept_prompt = "Please enter accept or reject: ";

static void cleanup_transfer(request *req);

server svr;
request *requestP;
int maxfd;
int record_fd;
int record_owner[ACCOUNT_NUM];
int receiver_fd[ACCOUNT_NUM];

static fd_set master_set, read_set, write_set;
static char msg[MAX_MSG_LEN];

static int send_text(int fd, const char *text) {
    /*
     * TODO 1: Send the entire string to this blocking client socket using
     * write(). Handle short writes and EINTR. Return 0 on success or -1
     * on failure (including a write that makes no progress).
     *
     * This is also used for the welcome message, so complete it first.
     */
    
    ssize_t nwritten, ntowrite;

    ntowrite = strlen(text);

    while (ntowrite > 0) {
      errno = 0;
      nwritten = write(fd, text, ntowrite);

      if (nwritten > 0) {
        ntowrite -= nwritten;
        text += nwritten;
        continue;
      } 

      if (errno != EINTR || nwritten == 0)
        return -1;

    }
    return 0;
}

static void init_request(request *req) {
    memset(req, 0, sizeof(*req));
    req->conn_fd = -1;
    req->peer_fd = -1;
    req->target_index = -1;
    req->state = READY;
    req->account_index = -1;
}

int append_input(request *req) {
    if (req->buf_len >= sizeof(req->buf)) {
        return INPUT_ERROR;
    }
    ssize_t n = read(req->conn_fd, req->buf + req->buf_len,
                     sizeof(req->buf) - req->buf_len);
    if (n == 0) {
        return INPUT_EOF;
    }
    if (n < 0) {
        if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
            return INPUT_RETRY;
        }
        return INPUT_ERROR;
    }
    req->buf_len += (size_t)n;
    return INPUT_DATA;
}

int pop_command(request *req, char *out, size_t out_size) {
    char *newline = memchr(req->buf, '\n', req->buf_len);
    if (newline == NULL) {
        return 0;
    }
    size_t consumed = (size_t)(newline - req->buf) + 1;
    size_t len = consumed - 1;
    if (len > 0 && req->buf[len - 1] == '\r') {
        --len;
    }
    if (len + 1 > out_size) {
        return -1;
    }
    memcpy(out, req->buf, len);
    out[len] = '\0';
    memmove(req->buf, req->buf + consumed, req->buf_len - consumed);
    req->buf_len -= consumed;
    return 1;
}

static int set_record_lock(int index, short type) {
    /*
     * TODO 2: Apply type to exactly one record using fcntl(F_SETLK).
     * Return the syscall result and preserve errno on failure.
     * The success stub is only for developing Task 1.
     */
    struct flock fl = {
      .l_type   = type,
      .l_whence = SEEK_SET,
      .l_start  = index * sizeof(account_record),
      .l_len    = sizeof(account_record)
    };
    return fcntl(record_fd, F_SETLK, &fl);
}

static void release_update(request *req) {
    if (req->state != WAIT_UPDATE) return;
    /* TODO 2: Release this request's update lock and matching local owner. */
    record_owner[req->account_index] = -1;
    if (set_record_lock(req->account_index, F_UNLCK) < 0)
      req->close_pending = true;
    req->state = READY;
    /*
     * TODO 1: Reset the update-related fields to their READY values.
     * Preserve the connection and input buffer. Repeated cleanup must be safe.
     */
}

static void close_client(int fd, fd_set *master) {
    cleanup_transfer(&requestP[fd]);
    release_update(&requestP[fd]);

    /*
     * TODO 3: Remove fd from the monitored set when master is non-NULL.
     * The sequential development loop passes NULL.
     */
     
    FD_CLR(fd, master);
    close(fd);
    init_request(&requestP[fd]);
}

/* Supplied infrastructure: close failed peer notifications outside handlers.
 * Call before select(), and skip close_pending clients in the readable batch.
 * This drains known cleanup work; it does not poll for network events.
 */
static void close_failed_clients(fd_set *master) {
    bool again;
    do {
        again = false;
        for (int fd = 0; fd < maxfd+1; ++fd) {
            if (requestP[fd].conn_fd >= 0 && requestP[fd].close_pending) {
                close_client(fd, master);
                again = true;
            }
        }
    } while (again);
}

static bool parse_int32(const char *text, int *value) {
    const char *digits = text;
    if (*digits == '+' || *digits == '-') ++digits;
    if (*digits == '\0') return false;
    for (const char *p = digits; *p; ++p) {
        if (*p < '0' || *p > '9') return false;
    }
    if (*text == '\0' || *text == ' ' || *text == '\t') {
        return false;
    }
    errno = 0;
    char *end = NULL;
    long parsed = strtol(text, &end, 10);
    if (errno == ERANGE || *end != '\0' ||
        parsed < INT_MIN || parsed > INT_MAX) {
        return false;
    }
    *value = (int)parsed;
    return true;
}

static bool parse_account_command(const char *line, const char *verb,
                                  int *index) {
    size_t verb_len = strlen(verb);
    if (strncmp(line, verb, verb_len) != 0 || line[verb_len] != ' ') {
        return false;
    }
    const char *arg = line + verb_len + 1;
    if (*arg == '\0' || strchr(arg, ' ') != NULL || strchr(arg, '\t') != NULL) {
        return false;
    }
    int id;
    if (!parse_int32(arg, &id) ||
        id < ACCOUNT_ID_START || id > ACCOUNT_ID_END) {
        return false;
    }
    *index = id - ACCOUNT_ID_START;
    return true;
}



static bool parse_delta_command(const char *line, int *delta) {
    const char prefix[] = "add ";
    if (strncmp(line, prefix, sizeof(prefix) - 1) != 0) {
        return false;
    }
    const char *arg = line + sizeof(prefix) - 1;
    if (*arg == '\0' || strchr(arg, ' ') != NULL || strchr(arg, '\t') != NULL) {
        return false;
    }
    return parse_int32(arg, delta);
}

static bool parse_transfer_command(const char *line, int *source,
                                   int *target, int *amount) {
    const char prefix[] = "transfer ";
    if (strncmp(line, prefix, sizeof(prefix) - 1) != 0) return false;
    char args[MAX_MSG_LEN];
    if (strlen(line) >= sizeof(args)) return false;
    strcpy(args, line + sizeof(prefix) - 1);
    char *second = strchr(args, ' ');
    if (second == NULL) return false;
    *second++ = '\0';
    char *third = strchr(second, ' ');
    if (third == NULL) return false;
    *third++ = '\0';
    int src, dst;
    if (!parse_int32(args, &src) || !parse_int32(second, &dst) ||
        !parse_int32(third, amount) || *amount <= 0 || src == dst ||
        src < ACCOUNT_ID_START || src > ACCOUNT_ID_END ||
        dst < ACCOUNT_ID_START || dst > ACCOUNT_ID_END) return false;
    *source = src - ACCOUNT_ID_START;
    *target = dst - ACCOUNT_ID_START;
    return true;
}

static int read_record_at(int index, account_record *record) {
    off_t offset = (off_t)index * (off_t)sizeof(*record);
    return pread(record_fd, record, sizeof(*record), offset) ==
                   (ssize_t)sizeof(*record)
               ? 0
               : -1;
}

static int write_record_at(int index, const account_record *record) {
    off_t offset = (off_t)index * (off_t)sizeof(*record);
    return pwrite(record_fd, record, sizeof(*record), offset) ==
                   (ssize_t)sizeof(*record)
               ? 0
               : -1;
}


/* A handler returns true to keep the connection, false to close it. */
static bool handle_ready(request *req, const char *line) {
    /* TODO 1: read <id>, update <id>, exit. Invalid input closes the client.
     * TODO 2: read takes a short shared lock; update retains a write lock.
     * Check local ownership too. A lock conflict immediately replies Locked.
     * After acquiring an update lock, read the current balance and enter
     * WAIT_UPDATE. There is no blocking update mode or retry state.
     */
    account_record record;
    int ret;

    if (parse_account_command(line, "read", &req->account_index)) {
      // error handled by default handler (without release_update and cleanup_transfer)

      // in-process lock
      if (record_owner[req->account_index] != -1)
        goto handle_ready_locked;
      
      errno = 0;
      ret = set_record_lock(req->account_index, F_RDLCK);

      // inter-process lock
      if (errno == EACCES || errno == EAGAIN)
        goto handle_ready_locked;

      if (ret < 0)
        return false;
        
      if (read_record_at(req->account_index, &record) < 0) {
        set_record_lock(req->account_index, F_UNLCK);
        return false;
      }
          

      if (set_record_lock(req->account_index, F_UNLCK) < 0)
        return false;
      
      req->current_balance = record.balance;

      snprintf(msg, MAX_MSG_LEN, 
               ">>> Account %d balance: %d\n", 
               req->account_index+ACCOUNT_ID_START, req->current_balance);
      if (send_text(req->conn_fd, msg) < 0)
        return false;
      if (send_text(req->conn_fd, ready_prompt) < 0)
        return false;
      return true;
    } 

    if (parse_account_command(line, "update", &req->account_index)) {
 
      // error handled by default handler (without release_update and cleanup_transfer)
      // in-process lock
      if (record_owner[req->account_index] != -1)
        goto handle_ready_locked;

      errno = 0;
      ret = set_record_lock(req->account_index, F_WRLCK);
      
      // inter-process lock
      if (errno == EACCES || errno == EAGAIN)
        goto handle_ready_locked;

      if (ret < 0)
        return false;

      record_owner[req->account_index] = req->conn_fd;
      req->state = WAIT_UPDATE;

      // error handled by release_udpate()
      if (read_record_at(req->account_index, &record) < 0)
        return false; 

      req->current_balance = record.balance;

      snprintf(msg, MAX_MSG_LEN, 
               ">>> Account %d balance: %d\n", 
               req->account_index+ACCOUNT_ID_START, req->current_balance);
      if (send_text(req->conn_fd, msg) < 0)
        return false;

      if (send_text(req->conn_fd, ">>> Update lock acquired.\n") < 0)
        return false;
      if (send_text(req->conn_fd, update_prompt) < 0)
        return false;
      return true;
    }

    if (strcmp(line, "exit") == 0) {
      send_text(req->conn_fd, ">>> Client exit.\n");
      return false;
    }

    send_text(req->conn_fd, ">>> [Error] Invalid command.\n");
    return false;

handle_ready_locked:
    // error handled by default handler (without release_update and cleanup_transfer)
    if (send_text(req->conn_fd, ">>> Locked.\n") < 0)
      return false;
    if (send_text(req->conn_fd, ready_prompt) < 0)
      return false;
    return true;
}

static bool handle_wait_update(request *req, const char *line) {
    /* TODO 1: add <delta>, close, exit.
     * Each valid add writes immediately and updates current_balance; remain
     * in WAIT_UPDATE, retaining the lock. A range error also stays here.
     * close releases this session and returns READY without closing the socket.
     * exit/invalid input/EOF clean up and close the socket. Never roll back
     * previously successful adds. cancel is invalid in WAIT_UPDATE.
     * TODO 2: only close/connection cleanup releases the update lock/owner.
     */
    int delta;
    long long new_balance;
    // error handled by release_update()
    if (parse_delta_command(line, &delta)) {
      new_balance = (long long)req->current_balance + (long long)delta; 
      if (new_balance > MAX_BALANCE || new_balance < 0) {
        if (send_text(req->conn_fd, ">>> [Error] Balance out of range.\n") < 0)
          return false;
        if (send_text(req->conn_fd, update_prompt) < 0)
          return false;
        return true;
      }  
      req->current_balance = new_balance;

      account_record new_val = {.id = req->account_index + ACCOUNT_ID_START,
                                .balance = req->current_balance};

      // error handled by release_update()
      if (write_record_at(req->account_index, &new_val) < 0)
        return false;    

      snprintf(msg, MAX_MSG_LEN, 
               ">>> Update successful.\n>>> Account %d balance: %d\nPlease enter add <delta> or close: ", 
               req->account_index+ACCOUNT_ID_START, req->current_balance);
      if (send_text(req->conn_fd, msg) < 0)
        return false;

      return true;  
    }

    if (strcmp(line, "close") == 0) {
      release_update(req);
      // error handled by default handler (without release_update and cleanup_transfer)
      if (send_text(req->conn_fd, ">>> Update closed.\n") < 0)
        return false;
      if (send_text(req->conn_fd, ready_prompt) < 0)
        return false;
      return true;
    }

    if (strcmp(line, "exit") == 0) {
      send_text(req->conn_fd, ">>> Client exit.\n");
      return false;
    }
      
   send_text(req->conn_fd, ">>> [Error] Invalid command.\n");
   return false;
}

/* TODO 4: Complete the two-client transfer lifecycle described in SPEC.md.
 * receiver_fd[] is registration only; it must not replace record_owner[].
 * Both record_owner entries of a pending offer belong to the sender fd.
 * Use the sender request to store the two indices, balances, amount and peer.
 * Set peer.close_pending if a peer notification fails; do not close a peer
 * inside a command handler. The supplied sweep handles those failures.
 */
static void cleanup_transfer(request *req) {
    /* TODO 4: Remove registration, release only this transfer's locks,
     * reset both participants and notify the surviving peer on disconnect.
     * No-op for READY/WAIT_UPDATE. Never commit during cleanup.
     */
    request *re = req;
    switch (req->state) {

    case WAIT_TRANSFER_IN:
      re = &requestP[req->peer_fd];

    case WAIT_TRANSFER_OUT:
      record_owner[re->account_index] = -1;
      record_owner[re->target_index] = -1;
      if (set_record_lock(re->account_index, F_UNLCK) < 0)
        re->close_pending = true;
      if (set_record_lock(re->target_index, F_UNLCK) < 0)
        re->close_pending = true;

      if (send_text(req->peer_fd, ">>> Transfer canceled: peer disconnected.\n") < 0)
        requestP[re->peer_fd].close_pending = true;
      if (send_text(req->peer_fd, ready_prompt) < 0)
        requestP[re->peer_fd].close_pending = true;

      re->state = READY; 
      req = &requestP[re->peer_fd];

    case WAIT_RECEIVE:
      req->state = READY;
      receiver_fd[req->account_index] = -1;

    case READY:
    case WAIT_UPDATE:
    default:
      break;
    }
    return;
}

static bool handle_transfer_ready(request *req, const char *line) {
    /* TODO 4: receive <id>, transfer <source> <target> <amount>.
     * Match a local receiver, check local owners, and try both F_WRLCK locks.
     * Any conflict: release acquired locks, reply Locked to the sender,
     * leave it READY, and preserve the receiver's WAIT_RECEIVE registration.
     * Never queue or automatically retry a failed transfer.
     * Only after BOTH locks succeed, read/check balances and create an offer.
     * Balance failure also releases both locks and preserves registration.
     */
    if (parse_account_command(line, "receive", &req->account_index)) {
      if (receiver_fd[req->account_index] != -1) {
        // default error handler
        if (send_text(req->conn_fd, ">>> [Error] Receiver already registered.\n") < 0)
          return false;
        if (send_text(req->conn_fd, ready_prompt) < 0)
          return false;
        return true;
      }
      snprintf(msg, MAX_MSG_LEN, ">>> Ready to receive on account %d.\n", 
                                  req->account_index + ACCOUNT_ID_START);
      // default error handler
      if (send_text(req->conn_fd, msg) < 0)
        return false;
      if (send_text(req->conn_fd, receive_prompt) < 0)
        return false;
      req->state = WAIT_RECEIVE;
      receiver_fd[req->account_index] = req->conn_fd;
      return true;
    }

    if (parse_transfer_command(line, &req->account_index, &req->target_index, &req->amount)) {
      int ret;
      req->peer_fd = receiver_fd[req->target_index];
      request *target_req;

      // check if target is in WAIT_RECEIVE
      if (req->peer_fd == -1 || requestP[req->peer_fd].state != WAIT_RECEIVE) {
        // default error handler
        if (send_text(req->conn_fd, ">>> [Error] Receiver unavailable.\n") < 0)
          return false;
        if (send_text(req->conn_fd, ready_prompt) < 0)
          return false;
        return true;
      }
      target_req = &requestP[req->peer_fd];
      target_req->peer_fd = req->conn_fd;

      // obtain source file write lock
      // error handled by default handler
      errno = 0;
      if (record_owner[req->account_index] != -1)
        goto handle_transfer_ready_locked;
      ret = set_record_lock(req->account_index, F_WRLCK);
      if (errno == EACCES || errno == EAGAIN)
        goto handle_transfer_ready_locked;
      if (ret < 0)
        return false;
      record_owner[req->account_index] = req->conn_fd;

      // obtain target file write lock
      // error handled by default handler
      errno = 0;
      if (record_owner[req->target_index] != -1) {
        record_owner[req->account_index] = -1;
        if (set_record_lock(req->account_index, F_UNLCK) < 0)
          return false;
        goto handle_transfer_ready_locked;
      }
      ret = set_record_lock(req->target_index, F_WRLCK);
      if (errno == EACCES || errno == EAGAIN) {
        record_owner[req->account_index] = -1;
        if (set_record_lock(req->account_index, F_UNLCK) < 0)
          return false;
        goto handle_transfer_ready_locked;
      }
      if (ret < 0) {
        record_owner[req->account_index] = -1;
        set_record_lock(req->account_index, F_UNLCK);
        return false;
      }
      record_owner[req->target_index] = req->conn_fd;

      // read target and source balance
      // error handled by default handler
      account_record record;
      if (read_record_at(req->target_index, &record) < 0) 
        goto release_lock_on_failure;
      req->target_balance = record.balance; 
      target_req->current_balance = record.balance;
      
      if (read_record_at(req->account_index, &record) < 0)
        goto release_lock_on_failure;
      req->current_balance = record.balance;
      
      long long target_new_balance, source_new_balance;
      target_new_balance = (long long)req->target_balance + (long long)req->amount;
      source_new_balance = (long long)req->current_balance - (long long)req->amount;
      if (target_new_balance > MAX_BALANCE  ||
          target_new_balance < 0            ||
          source_new_balance > MAX_BALANCE ||
          source_new_balance < 0) {
        if (send_text(req->conn_fd, ">>> [Error] Balance out of range.\n") < 0)
          goto release_lock_on_failure;
        if (send_text(req->conn_fd, ready_prompt) < 0)
          goto release_lock_on_failure;
        record_owner[req->account_index] = -1;
        record_owner[req->target_index] = -1;
        int ret1 = set_record_lock(req->account_index, F_UNLCK);
        int ret2 = set_record_lock(req->target_index, F_UNLCK);
        if (ret1 < 0 || ret2 < 0) {
          return false;
        }
        return true;
      }

      // error handled by default_handler
      if (send_text(req->conn_fd, ">>> Transfer requested.\n") < 0)
        goto release_lock_on_failure;
      if (send_text(req->conn_fd, transfer_prompt) < 0)
        goto release_lock_on_failure;
      
      // send receiver
      snprintf(msg, MAX_MSG_LEN, ">>> Transfer offer: %d -> %d, amount: %d\n",
                                  req->account_index + ACCOUNT_ID_START,
                                  req->target_index + ACCOUNT_ID_START,
                                  req->amount); 
      if (send_text(req->peer_fd, msg) < 0) {
        receiver_fd[req->target_index] = -1;
        requestP[req->peer_fd].close_pending = true;
        goto release_lock_on_failure;
      }
      if (send_text(req->peer_fd, accept_prompt) < 0) {
        receiver_fd[req->target_index] = -1;
        requestP[req->peer_fd].close_pending = true;
        goto release_lock_on_failure;
      }

      requestP[req->peer_fd].state = WAIT_TRANSFER_IN; 
      req->state = WAIT_TRANSFER_OUT;
      return true;
    }
    
    // error handled by default handler
    send_text(req->conn_fd, ">>> [Error] Invalid command.\n");
    return false;

handle_transfer_ready_locked:
    // error handled by default handler
    if (send_text(req->conn_fd, ">>> Locked.\n") < 0)
      return false;
    if (send_text(req->conn_fd, ready_prompt) < 0)
      return false;
    return true;

release_lock_on_failure:
    record_owner[req->target_index] = -1;
    record_owner[req->account_index] = -1;
    set_record_lock(req->target_index, F_UNLCK);
    set_record_lock(req->account_index, F_UNLCK);
    return false;
}

static bool handle_wait_transfer(request *req, const char *line) {
    /* TODO 4: Handle receive and transfer-confirmation states.
     * Only the matched receiver may accept/reject; only the sender cancels
     * a pending offer. Exit/invalid input use close_client() cleanup.
     * Complete/cancel/reject must release both locks and registration.
     */
    if (req->state == WAIT_RECEIVE && strcmp(line, "cancel") == 0) {
      // error handled by cleanup_transfer()
      if (send_text(req->conn_fd, ">>> Receive canceled.\n") < 0)
        return false;
      if (send_text(req->conn_fd, ready_prompt) < 0)
        return false;
      return true;
    }

    if (req->state == WAIT_TRANSFER_OUT && strcmp(line, "cancel") == 0) {
      // error handled by cleanup_transfer
      if (send_text(req->conn_fd, ">>> Transfer canceled.\n") < 0)
        return false;
      if (send_text(req->peer_fd, ">>> Transfer canceled.\n") < 0) {
        requestP[req->peer_fd].close_pending = true;
        return true;
      }

        
      // remove transfer, receive registration, set both client states to READY,
      // release write locks
      CLOSE_TRANSFER(req);

      // error handled by default handler
      if (send_text(req->conn_fd, ready_prompt) < 0)
        return false;
      if (send_text(req->peer_fd, ready_prompt) < 0)
        requestP[req->peer_fd].close_pending = true;
      return true;
    }

    if (strcmp(line, "exit") == 0) {
      // error handled by cleanup_transfer()
      send_text(req->conn_fd, ">>> Client exit.\n");
      return false;
    }

    if (req->state == WAIT_TRANSFER_IN && strcmp(line, "accept") == 0) {
      // error handled by cleanup_transfer()
      request *sender_req = &requestP[req->peer_fd];

      account_record sender_record = { .id = sender_req->account_index + ACCOUNT_ID_START,
                                       .balance = sender_req->current_balance - sender_req->amount};
      if (write_record_at(sender_req->account_index, &sender_record) < 0)
        // reap client upon transfer failure
        return false;

      account_record receiver_record = { .id = req->account_index + ACCOUNT_ID_START,
                                         .balance = req->current_balance + sender_req->amount};
      if (write_record_at(req->account_index, &receiver_record) < 0) {
        // transfer isn't complete, write back old value
        sender_record.balance = sender_req->current_balance;
        write_record_at(sender_req->account_index, &sender_record);
        // reap client upon transfer failure
        return false;
      }
      sender_req->current_balance = sender_record.balance;
      req->current_balance = receiver_record.balance;

      // error handled by cleanup_transfer
      snprintf(msg, MAX_MSG_LEN, ">>> Account %d balance: %d\n>>> Account %d balance: %d\n",
                                  sender_req->account_index + ACCOUNT_ID_START,
                                  sender_req->current_balance,
                                  req->account_index + ACCOUNT_ID_START,
                                  req->current_balance);
      if (send_text(req->conn_fd, ">>> Transfer completed.\n") < 0)
        return false;
      if (send_text(req->conn_fd, msg) < 0)
        return false;
      if (send_text(sender_req->conn_fd, ">>> Transfer completed.\n") < 0) {
        sender_req->close_pending = true;
        return true;
      }
      if (send_text(sender_req->conn_fd, msg) < 0) {
        sender_req->close_pending = true;
        return true;
      }

      CLOSE_TRANSFER(sender_req);

      // error handled by default handler
      if (send_text(req->conn_fd, ready_prompt) < 0)
        return false;
      if (send_text(sender_req->conn_fd, ready_prompt) < 0)
        sender_req->close_pending = true;
      return true;
    }

    if (req->state == WAIT_TRANSFER_IN && strcmp(line, "reject") == 0) {
      // error handled by cleanup_transer()
      if (send_text(req->conn_fd, ">>> Transfer rejected.\n") < 0)
        return false;
      if (send_text(req->peer_fd, ">>> Transfer rejected.\n") < 0) {
        requestP[req->peer_fd].close_pending = true;
        return true;
      }

      CLOSE_TRANSFER(&requestP[req->peer_fd]);

      // error handled by default handler
      if (send_text(req->conn_fd, ready_prompt) < 0)
        return false;
      if (send_text(req->peer_fd, ready_prompt) < 0)
        requestP[req->peer_fd].close_pending = true;
      return true;
    }
    
    // error handled by cleanup_transfer()
    send_text(req->conn_fd, ">>> [Error] Invalid command.\n");
    return false;
}

/* Supplied per-client state dispatcher. */
static bool handle_command(request *req, const char *line) {
    if (req->state == READY) {
        if (strncmp(line, "receive ", 8) == 0 ||
            strncmp(line, "transfer ", 9) == 0) {
            return handle_transfer_ready(req, line);
        }
        return handle_ready(req, line);
    }
    if (req->state == WAIT_UPDATE)
        return handle_wait_update(req, line);
    return handle_wait_transfer(req, line);
}





static bool drain_commands(request *req) {
    /* TODO 3: dispatch ALL complete lines in order and preserve a partial tail.
     * Stop and discard remaining input when a handler requests disconnection.
     * add remains WAIT_UPDATE; close returns READY, so later lines in the
     * same batch must be interpreted using the resulting state.
     */
     char line[MAX_MSG_LEN];
     int popped;
     int fd = req->conn_fd;

     while (1) {
       popped = pop_command(req, line, MAX_MSG_LEN);

       if (!popped)
         break;
       
       if (popped < 0) {
         send_text(fd, ">>> [Error] Invalid command.\n");
         return false;
       }

       if (!handle_command(req, line))
         return false;
         
     }
     return true;
}

static void init_server(unsigned short port) {
    struct sockaddr_in addr;
    int reuse = 1;
    gethostname(svr.hostname, sizeof(svr.hostname));
    svr.port = port;
    svr.listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (svr.listen_fd < 0) {
        ERR_EXIT("socket");
    }
    if (setsockopt(svr.listen_fd, SOL_SOCKET, SO_REUSEADDR,
                   &reuse, sizeof(reuse)) < 0) {
        ERR_EXIT("setsockopt");
    }
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port);
    if (bind(svr.listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        ERR_EXIT("bind");
    }
    if (listen(svr.listen_fd, 1024) < 0) {
        ERR_EXIT("listen");
    }
    maxfd = FD_SETSIZE;
    requestP = calloc((size_t)maxfd, sizeof(*requestP));
    if (requestP == NULL) {
        ERR_EXIT("calloc");
    }
    for (int i = 0; i < maxfd; ++i) {
        init_request(&requestP[i]);
    }
    for (int i = 0; i < ACCOUNT_NUM; ++i) {
        record_owner[i] = -1;
        receiver_fd[i] = -1;
    }
}


static void serve_clients(void) {
    /*
     * TODO 3: Replace this one-client-at-a-time loop with select().
     * Keep independent client states and partial input, and handle cleanup.
     * No lock-retry timer is needed; select may use a NULL timeout.
     * Call close_failed_clients(&master) before select(), skip close_pending
     * clients in a readable batch, and use drain_commands() after input.
     * The supplied sequential loop supports Tasks 1 and 2 development.
     * Implement this loop for Tasks 3 and 4. Transfer lock conflicts return
     * Locked immediately; no waiting states or automatic retries exist.
     */
    int newfd, nready, status;
    maxfd = svr.listen_fd;
    while (1) {
        close_failed_clients(&master_set);

        struct sockaddr_in peer;
        socklen_t peer_len = sizeof(peer);

        FD_SET(svr.listen_fd, &master_set);
        memcpy(&read_set, &master_set, sizeof(master_set));
        FD_CLR(svr.listen_fd, &master_set);
        memcpy(&write_set, &master_set, sizeof(master_set));

        errno = 0;
        nready = select(maxfd+1, &read_set, &write_set, NULL, NULL);
        
        if (nready == 0 || errno == EINTR)
          continue;

        if (nready < 0) 
          ERR_EXIT("select failure");

        // accept newfd if listen_fd is ready to read
        if (FD_ISSET(svr.listen_fd, &read_set)) {
          errno = 0;
          newfd = accept(svr.listen_fd, (struct sockaddr *)&peer, &peer_len);

          if (errno == EINTR || errno == EMFILE || errno == ENFILE) {
              continue;
          }

          if (newfd < 0) {
              ERR_EXIT("accept");
          }

          if (newfd >= FD_SETSIZE) {
              close(newfd);
              continue;
          }
          maxfd = maxfd > newfd ? maxfd : newfd;

          // blocking newfd
          FD_SET(newfd, &master_set);
          init_request(&requestP[newfd]);
          requestP[newfd].conn_fd = newfd;

          if (send_text(newfd, welcome_banner) < 0 ||
              send_text(newfd, ready_prompt) < 0) {
            requestP[newfd].close_pending = true;
          }
        }

        // process inputs of fd ready for read
        for (int fd = 0; fd < maxfd+1; fd++) {
          if (!FD_ISSET(fd, &read_set) || requestP[fd].close_pending
                                       || fd == svr.listen_fd)
            continue;   

          status = append_input(&requestP[fd]);
          
          if (status == INPUT_EOF || status == INPUT_ERROR)
            requestP[fd].close_pending = true;

          if (status == INPUT_RETRY)
            continue;
        }
        
        // output to fds ready for write
        for (int fd = 0; fd < maxfd+1; fd++) {

         if (!FD_ISSET(fd, &write_set) || requestP[fd].close_pending)
           continue;

         if (!drain_commands(&requestP[fd]))
           requestP[fd].close_pending = true;

        }
     }
}

int main(int argc, char **argv) {

    FD_ZERO(&read_set);
    FD_ZERO(&write_set);
    FD_ZERO(&master_set);

    if (argc != 2) {
        fprintf(stderr, "usage: %s <port>\n", argv[0]);
        return EXIT_FAILURE;
    }
    signal(SIGPIPE, SIG_IGN);
    record_fd = open(RECORD_PATH, O_RDWR);
    if (record_fd < 0) {
        ERR_EXIT("open accountRecord");
    }
    init_server((unsigned short)atoi(argv[1]));
    serve_clients();
    return EXIT_SUCCESS;
}
