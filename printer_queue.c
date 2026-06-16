#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/wait.h>
#include <sys/select.h>
#include <errno.h>
#include <time.h>
#include <signal.h>

#define MAX_PRINTERS 2
#define MAX_QUEUE 32
#define MAX_NAME_LEN 64
#define TASK_TIMEOUT_SEC 8
#define HEARTBEAT_INTERVAL 2

typedef enum {
    TASK_PENDING = 0,
    TASK_PRINTING,
    TASK_DONE,
    TASK_PAPER_OUT,
    TASK_JAMMED,
    TASK_CANCELLED,
    TASK_FAILED
} task_status_t;

typedef enum {
    PRINTER_IDLE = 0,
    PRINTER_BUSY,
    PRINTER_PAPER_OUT,
    PRINTER_JAMMED,
    PRINTER_DEAD
} printer_state_t;

typedef enum {
    MSG_PRINT = 1,
    MSG_CANCEL,
    MSG_STATUS,
    MSG_HEARTBEAT
} msg_type_t;

typedef struct {
    int id;
    char name[MAX_NAME_LEN];
    int pages;
    task_status_t status;
    time_t submit_time;
    time_t start_time;
    int assigned_printer;
} print_task_t;

typedef struct {
    msg_type_t type;
    int task_id;
    int pages;
    char task_name[MAX_NAME_LEN];
    task_status_t status;
    printer_state_t printer_state;
} message_t;

typedef struct {
    pid_t pid;
    int id;
    printer_state_t state;
    int pipe_to[2];
    int pipe_from[2];
    int current_task_id;
    time_t last_heartbeat;
    time_t task_start_time;
} printer_t;

typedef struct {
    print_task_t tasks[MAX_QUEUE];
    int count;
    int next_id;
} task_queue_t;

static task_queue_t g_queue;
static printer_t g_printers[MAX_PRINTERS];
static volatile int g_running = 1;

void queue_init(task_queue_t *q) {
    q->count = 0;
    q->next_id = 1;
}

int queue_add(task_queue_t *q, const char *name, int pages) {
    if (q->count >= MAX_QUEUE) return -1;
    print_task_t *t = &q->tasks[q->count];
    t->id = q->next_id++;
    strncpy(t->name, name, MAX_NAME_LEN - 1);
    t->name[MAX_NAME_LEN - 1] = '\0';
    t->pages = pages;
    t->status = TASK_PENDING;
    t->submit_time = time(NULL);
    t->start_time = 0;
    t->assigned_printer = -1;
    q->count++;
    return t->id;
}

print_task_t *queue_find(task_queue_t *q, int task_id) {
    for (int i = 0; i < q->count; i++) {
        if (q->tasks[i].id == task_id) return &q->tasks[i];
    }
    return NULL;
}

print_task_t *queue_get_pending(task_queue_t *q) {
    for (int i = 0; i < q->count; i++) {
        if (q->tasks[i].status == TASK_PENDING) return &q->tasks[i];
    }
    return NULL;
}

void queue_remove(task_queue_t *q, int task_id) {
    int idx = -1;
    for (int i = 0; i < q->count; i++) {
        if (q->tasks[i].id == task_id) { idx = i; break; }
    }
    if (idx < 0) return;
    for (int i = idx; i < q->count - 1; i++) {
        q->tasks[i] = q->tasks[i + 1];
    }
    q->count--;
}

void queue_remove_completed(task_queue_t *q) {
    int write_idx = 0;
    for (int i = 0; i < q->count; i++) {
        if (q->tasks[i].status != TASK_DONE &&
            q->tasks[i].status != TASK_CANCELLED &&
            q->tasks[i].status != TASK_FAILED &&
            q->tasks[i].status != TASK_PAPER_OUT &&
            q->tasks[i].status != TASK_JAMMED) {
            if (write_idx != i) q->tasks[write_idx] = q->tasks[i];
            write_idx++;
        }
    }
    q->count = write_idx;
}

const char *status_str(task_status_t s) {
    switch (s) {
        case TASK_PENDING:    return "等待中";
        case TASK_PRINTING:   return "打印中";
        case TASK_DONE:       return "已完成";
        case TASK_PAPER_OUT:  return "缺纸";
        case TASK_JAMMED:     return "卡纸";
        case TASK_CANCELLED:  return "已取消";
        case TASK_FAILED:     return "失败";
        default: return "未知";
    }
}

const char *printer_state_str(printer_state_t s) {
    switch (s) {
        case PRINTER_IDLE:      return "空闲";
        case PRINTER_BUSY:      return "忙碌";
        case PRINTER_PAPER_OUT: return "缺纸";
        case PRINTER_JAMMED:    return "卡纸";
        case PRINTER_DEAD:      return "宕机";
        default: return "未知";
    }
}

void signal_handler(int sig) {
    (void)sig;
    g_running = 0;
}

int send_message(int fd, message_t *msg) {
    return write(fd, msg, sizeof(message_t)) == sizeof(message_t) ? 0 : -1;
}

int recv_message(int fd, message_t *msg) {
    ssize_t n = read(fd, msg, sizeof(message_t));
    return n == sizeof(message_t) ? 0 : -1;
}

void printer_process(int id, int pipe_in, int pipe_out) {
    srand(time(NULL) ^ (getpid() << 8));
    printer_state_t state = PRINTER_IDLE;
    int current_task = -1;
    int pages_left = 0;
    char task_name[MAX_NAME_LEN] = {0};
    time_t last_heartbeat = time(NULL);

    printf("[打印机%d] 已启动，PID=%d\n", id, getpid());

    while (1) {
        fd_set rfds;
        struct timeval tv;
        FD_ZERO(&rfds);
        FD_SET(pipe_in, &rfds);
        tv.tv_sec = 1;
        tv.tv_usec = 0;

        int ret = select(pipe_in + 1, &rfds, NULL, NULL, &tv);
        if (ret < 0) {
            if (errno == EINTR) continue;
            break;
        }

        time_t now = time(NULL);

        if (now - last_heartbeat >= HEARTBEAT_INTERVAL) {
            message_t hb;
            memset(&hb, 0, sizeof(hb));
            hb.type = MSG_HEARTBEAT;
            hb.printer_state = state;
            hb.task_id = current_task;
            send_message(pipe_out, &hb);
            last_heartbeat = now;
        }

        if (state == PRINTER_BUSY && pages_left > 0) {
            int fail_roll = rand() % 100;
            if (fail_roll < 3) {
                printf("[打印机%d] ⚠️  卡纸！任务 \"%s\" 剩余%d页\n", id, task_name, pages_left);
                state = PRINTER_JAMMED;
                message_t msg;
                memset(&msg, 0, sizeof(msg));
                msg.type = MSG_STATUS;
                msg.task_id = current_task;
                msg.status = TASK_JAMMED;
                msg.printer_state = PRINTER_JAMMED;
                send_message(pipe_out, &msg);
                current_task = -1;
                pages_left = 0;
                task_name[0] = '\0';
                continue;
            } else if (fail_roll < 5) {
                printf("[打印机%d] 📭 缺纸！任务 \"%s\" 剩余%d页\n", id, task_name, pages_left);
                state = PRINTER_PAPER_OUT;
                message_t msg;
                memset(&msg, 0, sizeof(msg));
                msg.type = MSG_STATUS;
                msg.task_id = current_task;
                msg.status = TASK_PAPER_OUT;
                msg.printer_state = PRINTER_PAPER_OUT;
                send_message(pipe_out, &msg);
                current_task = -1;
                pages_left = 0;
                task_name[0] = '\0';
                continue;
            }

            pages_left--;
            printf("[打印机%d] 📄 打印 \"%s\" ... 剩余%d页\n", id, task_name, pages_left);
            usleep((rand() % 300 + 200) * 1000);

            if (pages_left == 0) {
                printf("[打印机%d] ✅ 任务完成：\"%s\"\n", id, task_name);
                state = PRINTER_IDLE;
                message_t msg;
                memset(&msg, 0, sizeof(msg));
                msg.type = MSG_STATUS;
                msg.task_id = current_task;
                msg.status = TASK_DONE;
                msg.printer_state = PRINTER_IDLE;
                send_message(pipe_out, &msg);
                current_task = -1;
                task_name[0] = '\0';
            }
        }

        if (ret > 0 && FD_ISSET(pipe_in, &rfds)) {
            message_t msg;
            if (recv_message(pipe_in, &msg) < 0) break;

            switch (msg.type) {
                case MSG_PRINT:
                    if (state == PRINTER_PAPER_OUT || state == PRINTER_JAMMED) {
                        printf("[打印机%d] 当前状态为%s，无法接收新任务\n",
                               id, printer_state_str(state));
                        message_t reply;
                        memset(&reply, 0, sizeof(reply));
                        reply.type = MSG_STATUS;
                        reply.task_id = msg.task_id;
                        reply.status = (state == PRINTER_PAPER_OUT) ? TASK_PAPER_OUT : TASK_JAMMED;
                        reply.printer_state = state;
                        send_message(pipe_out, &reply);
                    } else {
                        current_task = msg.task_id;
                        pages_left = msg.pages;
                        strncpy(task_name, msg.task_name, MAX_NAME_LEN - 1);
                        task_name[MAX_NAME_LEN - 1] = '\0';
                        state = PRINTER_BUSY;
                        printf("[打印机%d] 🚀 开始打印：\"%s\" (%d页)\n", id, task_name, pages_left);
                        message_t reply;
                        memset(&reply, 0, sizeof(reply));
                        reply.type = MSG_STATUS;
                        reply.task_id = msg.task_id;
                        reply.status = TASK_PRINTING;
                        reply.printer_state = PRINTER_BUSY;
                        send_message(pipe_out, &reply);
                    }
                    break;

                case MSG_CANCEL:
                    if (current_task == msg.task_id) {
                        printf("[打印机%d] 🛑 任务已取消：\"%s\"\n", id, task_name);
                        state = PRINTER_IDLE;
                        current_task = -1;
                        pages_left = 0;
                        task_name[0] = '\0';
                        message_t reply;
                        memset(&reply, 0, sizeof(reply));
                        reply.type = MSG_STATUS;
                        reply.task_id = msg.task_id;
                        reply.status = TASK_CANCELLED;
                        reply.printer_state = PRINTER_IDLE;
                        send_message(pipe_out, &reply);
                    }
                    break;

                default:
                    break;
            }
        }
    }

    printf("[打印机%d] 进程退出\n", id);
    close(pipe_in);
    close(pipe_out);
    exit(0);
}

void print_queue_status(void) {
    printf("\n========== 打印队列状态 ==========\n");
    printf("队列中任务数: %d\n", g_queue.count);
    for (int i = 0; i < g_queue.count; i++) {
        print_task_t *t = &g_queue.tasks[i];
        printf("  任务#%d: %-20s 页数:%-4d 状态:%s",
               t->id, t->name, t->pages, status_str(t->status));
        if (t->assigned_printer >= 0)
            printf(" (打印机%d)", t->assigned_printer);
        printf("\n");
    }
    printf("\n打印机状态:\n");
    for (int i = 0; i < MAX_PRINTERS; i++) {
        printer_t *p = &g_printers[i];
        printf("  打印机%d: PID=%-6d 状态:%-8s 当前任务:#%d\n",
               p->id, p->pid, printer_state_str(p->state), p->current_task_id);
    }
    printf("==================================\n\n");
}

void dispatch_tasks(void) {
    print_task_t *task;
    while ((task = queue_get_pending(&g_queue)) != NULL) {
        int assigned = 0;
        for (int i = 0; i < MAX_PRINTERS; i++) {
            printer_t *p = &g_printers[i];
            if (p->state == PRINTER_IDLE) {
                message_t msg;
                memset(&msg, 0, sizeof(msg));
                msg.type = MSG_PRINT;
                msg.task_id = task->id;
                msg.pages = task->pages;
                strncpy(msg.task_name, task->name, MAX_NAME_LEN - 1);

                if (send_message(p->pipe_to[1], &msg) == 0) {
                    p->state = PRINTER_BUSY;
                    p->current_task_id = task->id;
                    p->task_start_time = time(NULL);
                    task->status = TASK_PRINTING;
                    task->start_time = time(NULL);
                    task->assigned_printer = p->id;
                    printf("[调度器] 任务#%d \"%s\" 分配给打印机%d\n",
                           task->id, task->name, p->id);
                    assigned = 1;
                }
                break;
            }
        }
        if (!assigned) break;
    }
}

void check_timeouts(void) {
    time_t now = time(NULL);
    for (int i = 0; i < MAX_PRINTERS; i++) {
        printer_t *p = &g_printers[i];
        if (p->state == PRINTER_DEAD) continue;

        if (now - p->last_heartbeat > TASK_TIMEOUT_SEC + 2) {
            printf("[调度器] ⚠️  打印机%d 心跳超时，标记为宕机\n", p->id);
            p->state = PRINTER_DEAD;

            if (p->current_task_id > 0) {
                print_task_t *t = queue_find(&g_queue, p->current_task_id);
                if (t) {
                    printf("[调度器] 任务#%d \"%s\" 因打印机宕机，重新排队\n",
                           t->id, t->name);
                    t->status = TASK_PENDING;
                    t->assigned_printer = -1;
                    t->start_time = 0;
                }
                p->current_task_id = -1;
            }
            continue;
        }

        if (p->state == PRINTER_BUSY && p->current_task_id > 0 &&
            now - p->task_start_time > TASK_TIMEOUT_SEC) {
            printf("[调度器] ⏰ 打印机%d 任务超时（>%d秒），任务#%d重新排队\n",
                   p->id, TASK_TIMEOUT_SEC, p->current_task_id);

            message_t cancel;
            memset(&cancel, 0, sizeof(cancel));
            cancel.type = MSG_CANCEL;
            cancel.task_id = p->current_task_id;
            send_message(p->pipe_to[1], &cancel);

            print_task_t *t = queue_find(&g_queue, p->current_task_id);
            if (t) {
                t->status = TASK_PENDING;
                t->assigned_printer = -1;
                t->start_time = 0;
            }

            p->state = PRINTER_IDLE;
            p->current_task_id = -1;
        }
    }
}

void check_state_consistency(void) {
    for (int i = 0; i < MAX_PRINTERS; i++) {
        printer_t *p = &g_printers[i];
        if (p->current_task_id > 0) {
            print_task_t *t = queue_find(&g_queue, p->current_task_id);
            if (t && t->status != TASK_PRINTING) {
                printf("[调度器] 状态修正: 打印机%d的任务#%d状态不匹配，重置为等待中\n",
                       p->id, p->current_task_id);
                t->status = TASK_PENDING;
                t->assigned_printer = -1;
                p->current_task_id = -1;
                if (p->state == PRINTER_BUSY) {
                    p->state = PRINTER_IDLE;
                }
            }
        }
    }

    for (int i = 0; i < g_queue.count; i++) {
        print_task_t *t = &g_queue.tasks[i];
        if (t->status == TASK_PRINTING && t->assigned_printer >= 0) {
            printer_t *p = &g_printers[t->assigned_printer];
            if (p->state != PRINTER_BUSY || p->current_task_id != t->id) {
                printf("[调度器] 状态修正: 任务#%d \"%s\" 显示打印中，但打印机%d不匹配，重置为等待中\n",
                       t->id, t->name, t->assigned_printer);
                t->status = TASK_PENDING;
                t->assigned_printer = -1;
            }
        } else if (t->status == TASK_PRINTING && t->assigned_printer < 0) {
            printf("[调度器] 状态修正: 任务#%d \"%s\" 显示打印中，但未分配打印机，重置为等待中\n",
                   t->id, t->name);
            t->status = TASK_PENDING;
        }
    }
}

int spawn_printer(int id) {
    printer_t *p = &g_printers[id];
    p->id = id;
    p->state = PRINTER_IDLE;
    p->current_task_id = -1;
    p->last_heartbeat = time(NULL);
    p->task_start_time = 0;

    if (pipe(p->pipe_to) < 0 || pipe(p->pipe_from) < 0) {
        perror("pipe");
        return -1;
    }

    pid_t pid = fork();
    if (pid < 0) {
        perror("fork");
        return -1;
    }

    if (pid == 0) {
        close(p->pipe_to[1]);
        close(p->pipe_from[0]);
        printer_process(id, p->pipe_to[0], p->pipe_from[1]);
        _exit(0);
    }

    p->pid = pid;
    close(p->pipe_to[0]);
    close(p->pipe_from[1]);
    return 0;
}

void handle_messages(void) {
    for (int i = 0; i < MAX_PRINTERS; i++) {
        printer_t *p = &g_printers[i];
        if (p->state == PRINTER_DEAD) continue;

        fd_set rfds;
        struct timeval tv;
        FD_ZERO(&rfds);
        FD_SET(p->pipe_from[0], &rfds);
        tv.tv_sec = 0;
        tv.tv_usec = 0;

        int ret = select(p->pipe_from[0] + 1, &rfds, NULL, NULL, &tv);
        if (ret <= 0) continue;

        message_t msg;
        if (recv_message(p->pipe_from[0], &msg) < 0) {
            printf("[调度器] 打印机%d 连接断开\n", p->id);
            p->state = PRINTER_DEAD;
            continue;
        }

        p->last_heartbeat = time(NULL);

        if (msg.type == MSG_HEARTBEAT) {
            if (p->state == PRINTER_DEAD) continue;

            if (msg.task_id == p->current_task_id) {
                if (p->state == PRINTER_BUSY && msg.printer_state == PRINTER_IDLE) {
                    printf("[调度器] 打印机%d 状态变化: %s -> %s\n",
                           p->id, printer_state_str(p->state),
                           printer_state_str(msg.printer_state));
                    p->state = msg.printer_state;
                    p->current_task_id = -1;
                } else if (p->state == PRINTER_IDLE && msg.printer_state != PRINTER_BUSY) {
                    if (p->state != msg.printer_state) {
                        printf("[调度器] 打印机%d 状态变化: %s -> %s\n",
                               p->id, printer_state_str(p->state),
                               printer_state_str(msg.printer_state));
                    }
                    p->state = msg.printer_state;
                } else if (msg.printer_state == PRINTER_PAPER_OUT ||
                           msg.printer_state == PRINTER_JAMMED) {
                    if (p->state != msg.printer_state) {
                        printf("[调度器] 打印机%d 状态变化: %s -> %s\n",
                               p->id, printer_state_str(p->state),
                               printer_state_str(msg.printer_state));
                    }
                    p->state = msg.printer_state;
                }
            } else if (p->current_task_id == -1 && msg.task_id == -1) {
                if (p->state != msg.printer_state &&
                    msg.printer_state != PRINTER_BUSY) {
                    printf("[调度器] 打印机%d 状态变化: %s -> %s\n",
                           p->id, printer_state_str(p->state),
                           printer_state_str(msg.printer_state));
                    p->state = msg.printer_state;
                }
            }
            continue;
        }

        if (msg.type == MSG_STATUS) {
            print_task_t *t = queue_find(&g_queue, msg.task_id);
            if (t) {
                task_status_t old_status = t->status;
                t->status = msg.status;
                if (msg.status == TASK_DONE ||
                    msg.status == TASK_CANCELLED ||
                    msg.status == TASK_FAILED ||
                    msg.status == TASK_PAPER_OUT ||
                    msg.status == TASK_JAMMED) {
                    if (old_status != msg.status) {
                        printf("[调度器] 📢 任务#%d \"%s\" 状态: %s\n",
                               t->id, t->name, status_str(msg.status));
                    }
                    if (msg.printer_state == PRINTER_IDLE ||
                        msg.status == TASK_DONE ||
                        msg.status == TASK_CANCELLED) {
                        p->state = PRINTER_IDLE;
                        p->current_task_id = -1;
                    } else {
                        p->state = msg.printer_state;
                        p->current_task_id = -1;
                    }
                    if (msg.status == TASK_PAPER_OUT || msg.status == TASK_JAMMED) {
                        t->status = TASK_PENDING;
                        t->assigned_printer = -1;
                        t->start_time = 0;
                    }
                }
            }

            if (msg.status == TASK_PRINTING) {
                p->state = PRINTER_BUSY;
                p->task_start_time = time(NULL);
            }
        }
    }
}

void demo_run(void) {
    int tasks_added = 0;
    time_t start = time(NULL);
    int demo_cancelled = 0;

    printf("\n=== 打印队列演示开始 ===\n\n");

    const char *task_names[] = {
        "年度报告.pdf",
        "财务报表.xlsx",
        "项目设计稿.png",
        "合同文档.docx",
        "技术方案.pdf",
        "会议纪要.doc",
        "产品手册.pdf",
        "测试报告.pdf"
    };

    while (g_running) {
        time_t now = time(NULL);
        int elapsed = (int)(now - start);

        if (elapsed >= 1 && tasks_added == 0) {
            for (int i = 0; i < 4; i++) {
                int pages = rand() % 5 + 2;
                queue_add(&g_queue, task_names[i], pages);
                printf("[调度器] ➕ 提交任务: %s (%d页)\n", task_names[i], pages);
            }
            tasks_added = 1;
            dispatch_tasks();
            print_queue_status();
        }

        if (elapsed >= 6 && tasks_added == 1) {
            for (int i = 4; i < 6; i++) {
                int pages = rand() % 4 + 2;
                queue_add(&g_queue, task_names[i], pages);
                printf("[调度器] ➕ 提交任务: %s (%d页)\n", task_names[i], pages);
            }
            tasks_added = 2;
            dispatch_tasks();
            print_queue_status();
        }

        if (elapsed >= 12 && !demo_cancelled) {
            for (int i = 6; i < 8; i++) {
                int pages = rand() % 6 + 3;
                queue_add(&g_queue, task_names[i], pages);
                printf("[调度器] ➕ 提交任务: %s (%d页)\n", task_names[i], pages);
            }
            demo_cancelled = 1;
            dispatch_tasks();
            print_queue_status();
        }

        handle_messages();
        check_timeouts();
        check_state_consistency();
        dispatch_tasks();
        queue_remove_completed(&g_queue);

        int pending = 0;
        for (int i = 0; i < g_queue.count; i++) {
            if (g_queue.tasks[i].status == TASK_PENDING ||
                g_queue.tasks[i].status == TASK_PRINTING) {
                pending++;
            }
        }

        int all_dead = 1;
        for (int i = 0; i < MAX_PRINTERS; i++) {
            if (g_printers[i].state != PRINTER_DEAD) {
                all_dead = 0;
                break;
            }
        }

        if (all_dead && g_queue.count > 0) {
            printf("\n[调度器] ⚠️  所有打印机都已宕机！剩余%d个任务无法完成\n", pending);
            break;
        }

        if (g_queue.count == 0 && tasks_added >= 2) {
            printf("\n[调度器] 所有任务处理完毕\n");
            break;
        }

        if (all_dead && g_queue.count == 0 && tasks_added >= 2) {
            printf("\n[调度器] 所有任务处理完毕（打印机全部宕机前已完成）\n");
            break;
        }

        if (elapsed > 30) {
            printf("\n[调度器] ⏱️  演示时间到，结束\n");
            break;
        }

        usleep(200000);
    }

    printf("\n=== 演示结束 ===\n");
    check_state_consistency();
    queue_remove_completed(&g_queue);
    print_queue_status();
}

int main(void) {
    srand(time(NULL));
    signal(SIGINT, signal_handler);
    signal(SIGPIPE, SIG_IGN);

    queue_init(&g_queue);
    memset(g_printers, 0, sizeof(g_printers));

    printf("========================================\n");
    printf("   打印队列父子进程演示\n");
    printf("   父进程 = 调度器\n");
    printf("   子进程 = 打印机 (共%d台)\n", MAX_PRINTERS);
    printf("========================================\n\n");

    for (int i = 0; i < MAX_PRINTERS; i++) {
        if (spawn_printer(i) < 0) {
            fprintf(stderr, "启动打印机%d失败\n", i);
            return 1;
        }
        printf("[调度器] 打印机%d 已启动 (PID=%d)\n", i, g_printers[i].pid);
    }

    demo_run();

    printf("\n[调度器] 正在关闭所有打印机...\n");
    for (int i = 0; i < MAX_PRINTERS; i++) {
        if (g_printers[i].state != PRINTER_DEAD) {
            close(g_printers[i].pipe_to[1]);
            close(g_printers[i].pipe_from[0]);
            kill(g_printers[i].pid, SIGTERM);
            waitpid(g_printers[i].pid, NULL, 0);
            printf("[调度器] 打印机%d 已关闭\n", i);
        }
    }

    printf("[调度器] 程序结束\n");
    return 0;
}
