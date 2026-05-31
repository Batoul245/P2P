#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <pthread.h>

#define BUFFER_SIZE 1024
#define MAX_PEERS   10
#define MAX_FILES   20
#define MAX_USERS   20
#define MAX_DEVICES 10

/* ─── Data Structures ─────────────────────────────────────────── */

typedef struct {
    char username[64];
    char password[64];
    char role[16];      /* admin / supervisor / student */
    int  active;
} User;

typedef struct {
    char node_id[32];
    char ip[32];
    int  port;
    int  connected;
} Peer;

typedef struct {
    char file_id[32];
    char filename[128];
    char owner[64];
    char permission[16]; /* private / shared / public */
    long size;
} FileEntry;

typedef struct {
    char device_id[32];
    char ip[32];
    int  port;
    int  online;
    int  cpu;
    int  ram;
    int  storage;
} Device;

typedef struct {
    char exp_id[32];
    char title[128];
    char student[64];
    char device_id[32];
    char scheduled_time[32];
    char result[256];
    int  done;
} Experiment;

/* ─── Global State ────────────────────────────────────────────── */

static char      g_node_id[32];
static char      g_my_ip[32];
static int       g_my_port;
static User      g_users[MAX_USERS];
static int       g_user_count   = 0;
static Peer      g_peers[MAX_PEERS];
static int       g_peer_count   = 0;
static FileEntry g_files[MAX_FILES];
static int       g_file_count   = 0;
static Device    g_devices[MAX_DEVICES];
static int       g_device_count = 0;
static Experiment g_experiments[MAX_FILES];
static int       g_exp_count    = 0;
static char      g_logged_user[64];
static char      g_logged_role[16];

/* ─── Mutexes (one per shared resource) ──────────────────────── */

static pthread_mutex_t g_mutex_peers   = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t g_mutex_files   = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t g_mutex_devices = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t g_mutex_users   = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t g_mutex_exps    = PTHREAD_MUTEX_INITIALIZER;

/* ─── Utility ─────────────────────────────────────────────────── */

void clear_screen() {
    printf("\033[2J\033[H");
}

void print_line() {
    printf("─────────────────────────────────────────────\n");
}

void print_header(const char *title) {
    print_line();
    printf("  Smart Lab Management System  |  Node: %s\n", g_node_id);
    printf("  User: %-20s Role: %s\n", g_logged_user, g_logged_role);
    print_line();
    printf("  %s\n", title);
    print_line();
}

/* ─── Network: connect to peer ────────────────────────────────── */

int connect_to_peer(const char *ip, int port) {
    int sock_fd;
    struct sockaddr_in addr;

    sock_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (sock_fd < 0) {
        perror("socket failed");
        return -1;
    }

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(port);

    if (inet_pton(AF_INET, ip, &addr.sin_addr) <= 0) {
        fprintf(stderr, "Invalid IP: %s\n", ip);
        close(sock_fd);
        return -1;
    }

    if (connect(sock_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(sock_fd);
        return -1;
    }

    return sock_fd;
}

/* ─── Network: send message to peer ──────────────────────────── */

int send_message_to_peer(const char *ip, int port, const char *msg) {
    int fd = connect_to_peer(ip, port);
    if (fd < 0) {
        printf("  [!] Cannot reach peer %s:%d\n", ip, port);
        return -1;
    }

    char buf[BUFFER_SIZE];
    memset(buf, 0, BUFFER_SIZE);
    snprintf(buf, BUFFER_SIZE - 1, "%s", msg);

    if (send(fd, buf, strlen(buf), 0) < 0) {
        perror("send failed");
        close(fd);
        return -1;
    }

    memset(buf, 0, BUFFER_SIZE);
    ssize_t n = recv(fd, buf, BUFFER_SIZE - 1, 0);
    if (n > 0) {
        buf[n] = '\0';
        printf("  [Peer %s:%d] %s\n", ip, port, buf);
    }

    close(fd);
    return 0;
}

/* ─── Module 1: Peer Discovery ────────────────────────────────── */

void register_peer(const char *node_id, const char *ip, int port) {
    pthread_mutex_lock(&g_mutex_peers);
    int i;
    for (i = 0; i < g_peer_count; i++) {
        if (strcmp(g_peers[i].node_id, node_id) == 0) {
            g_peers[i].connected = 1;
            pthread_mutex_unlock(&g_mutex_peers);
            printf("  [P2P] Peer already known: %s\n", node_id);
            return;
        }
    }
    if (g_peer_count >= MAX_PEERS) {
        pthread_mutex_unlock(&g_mutex_peers);
        printf("  [!] Peer table full.\n");
        return;
    }
    strncpy(g_peers[g_peer_count].node_id, node_id, 31);
    strncpy(g_peers[g_peer_count].ip,      ip,      31);
    g_peers[g_peer_count].port      = port;
    g_peers[g_peer_count].connected = 1;
    g_peer_count++;
    pthread_mutex_unlock(&g_mutex_peers);
    printf("  [P2P] Peer registered: %s @ %s:%d\n", node_id, ip, port);
}

void discover_peers() {
    print_header("Discover Peers");
    char ip[32];
    char id[32];
    int  port;

    printf("  Enter Peer Node-ID : "); fflush(stdout);
    if (fgets(id, sizeof(id), stdin) == NULL) return;
    id[strcspn(id, "\n")] = '\0';

    printf("  Enter Peer IP      : "); fflush(stdout);
    if (fgets(ip, sizeof(ip), stdin) == NULL) return;
    ip[strcspn(ip, "\n")] = '\0';

    printf("  Enter Peer Port    : "); fflush(stdout);
    scanf("%d", &port);
    getchar();

    register_peer(id, ip, port);

    /* try to announce ourselves */
    char msg[BUFFER_SIZE];
    snprintf(msg, BUFFER_SIZE - 1, "HELLO|%s|%s|%d", g_node_id, g_my_ip, g_my_port);
    send_message_to_peer(ip, port, msg);
}

void show_peers() {
    print_header("Known Peers");
    pthread_mutex_lock(&g_mutex_peers);
    if (g_peer_count == 0) {
        pthread_mutex_unlock(&g_mutex_peers);
        printf("  No peers registered yet.\n");
        return;
    }
    printf("  %-4s %-20s %-16s %-6s %-10s\n",
           "No.", "Node-ID", "IP", "Port", "Status");
    print_line();
    int i;
    for (i = 0; i < g_peer_count; i++) {
        printf("  %-4d %-20s %-16s %-6d %-10s\n",
               i + 1,
               g_peers[i].node_id,
               g_peers[i].ip,
               g_peers[i].port,
               g_peers[i].connected ? "Online" : "Offline");
    }
    pthread_mutex_unlock(&g_mutex_peers);
}

void broadcast_to_peers(const char *msg) {
    int i;
    printf("  [P2P] Broadcasting to %d peers...\n", g_peer_count);
    for (i = 0; i < g_peer_count; i++) {
        if (g_peers[i].connected) {
            send_message_to_peer(g_peers[i].ip, g_peers[i].port, msg);
        }
    }
}

/* ─── Module 2: User Management ───────────────────────────────── */

void seed_default_users() {
    strncpy(g_users[0].username, "admin",      63);
    strncpy(g_users[0].password, "admin123",   63);
    strncpy(g_users[0].role,     "admin",      15);
    g_users[0].active = 1;

    strncpy(g_users[1].username, "supervisor", 63);
    strncpy(g_users[1].password, "super123",   63);
    strncpy(g_users[1].role,     "supervisor", 15);
    g_users[1].active = 1;

    strncpy(g_users[2].username, "student1",   63);
    strncpy(g_users[2].password, "stu123",     63);
    strncpy(g_users[2].role,     "student",    15);
    g_users[2].active = 1;

    g_user_count = 3;
}

int login() {
    char uname[64], pass[64];
    int  tries = 0;

    while (tries < 3) {
        clear_screen();
        print_line();
        printf("  Smart Lab Management System  |  P2P Node: %s\n", g_node_id);
        print_line();
        printf("  LOGIN\n");
        print_line();
        printf("  Username: "); fflush(stdout);
        if (fgets(uname, sizeof(uname), stdin) == NULL) return 0;
        uname[strcspn(uname, "\n")] = '\0';

        printf("  Password: "); fflush(stdout);
        if (fgets(pass, sizeof(pass), stdin) == NULL) return 0;
        pass[strcspn(pass, "\n")] = '\0';

        int i;
        for (i = 0; i < g_user_count; i++) {
            if (strcmp(g_users[i].username, uname) == 0 &&
                strcmp(g_users[i].password, pass)  == 0 &&
                g_users[i].active) {
                strncpy(g_logged_user, g_users[i].username, 63);
                strncpy(g_logged_role, g_users[i].role,     15);
                printf("  [OK] Welcome, %s! Role: %s\n\n", uname, g_users[i].role);
                sleep(1);
                return 1;
            }
        }
        tries++;
        printf("  [!] Wrong credentials. Attempt %d/3.\n", tries);
        sleep(1);
    }

    printf("  [!] Account locked for 15 minutes.\n");
    return 0;
}

void manage_users() {
    if (strcmp(g_logged_role, "admin") != 0) {
        printf("  [!] Access denied. Admin only.\n");
        return;
    }

    print_header("User Management");
    printf("  1. List Users\n");
    printf("  2. Add User\n");
    printf("  3. Delete User\n");
    printf("  4. Back\n");
    print_line();
    printf("  Choice: "); fflush(stdout);

    int choice;
    scanf("%d", &choice);
    getchar();

    if (choice == 1) {
        pthread_mutex_lock(&g_mutex_users);
        printf("\n  %-4s %-20s %-16s %-10s\n", "No.", "Username", "Role", "Status");
        print_line();
        int i;
        for (i = 0; i < g_user_count; i++) {
            printf("  %-4d %-20s %-16s %-10s\n",
                   i + 1,
                   g_users[i].username,
                   g_users[i].role,
                   g_users[i].active ? "Active" : "Inactive");
        }
        pthread_mutex_unlock(&g_mutex_users);
    } else if (choice == 2) {
        pthread_mutex_lock(&g_mutex_users);
        if (g_user_count >= MAX_USERS) {
            pthread_mutex_unlock(&g_mutex_users);
            printf("  [!] User table full.\n");
            return;
        }
        pthread_mutex_unlock(&g_mutex_users);

        char tmp_uname[64], tmp_pass[64], tmp_role[16];
        printf("  Username : "); fflush(stdout);
        fgets(tmp_uname, 64, stdin);
        tmp_uname[strcspn(tmp_uname, "\n")] = '\0';

        printf("  Password : "); fflush(stdout);
        fgets(tmp_pass, 64, stdin);
        tmp_pass[strcspn(tmp_pass, "\n")] = '\0';

        printf("  Role (admin/supervisor/student): "); fflush(stdout);
        fgets(tmp_role, 16, stdin);
        tmp_role[strcspn(tmp_role, "\n")] = '\0';

        pthread_mutex_lock(&g_mutex_users);
        strncpy(g_users[g_user_count].username, tmp_uname, 63);
        strncpy(g_users[g_user_count].password, tmp_pass,  63);
        strncpy(g_users[g_user_count].role,     tmp_role,  15);
        g_users[g_user_count].active = 1;
        g_user_count++;
        pthread_mutex_unlock(&g_mutex_users);
        printf("  [OK] User added.\n");

    } else if (choice == 3) {
        printf("  Username to delete: "); fflush(stdout);
        char uname[64];
        fgets(uname, sizeof(uname), stdin);
        uname[strcspn(uname, "\n")] = '\0';

        pthread_mutex_lock(&g_mutex_users);
        int i;
        for (i = 0; i < g_user_count; i++) {
            if (strcmp(g_users[i].username, uname) == 0) {
                g_users[i].active = 0;
                pthread_mutex_unlock(&g_mutex_users);
                printf("  [OK] User '%s' deactivated.\n", uname);
                return;
            }
        }
        pthread_mutex_unlock(&g_mutex_users);
        printf("  [!] User not found.\n");
    }
}

/* ─── Module 3: Device Management ─────────────────────────────── */

void seed_devices() {
    strncpy(g_devices[0].device_id, "DEV-001", 31);
    strncpy(g_devices[0].ip,        "127.0.0.1", 31);
    g_devices[0].port    = 9001;
    g_devices[0].online  = 1;
    g_devices[0].cpu     = 35;
    g_devices[0].ram     = 60;
    g_devices[0].storage = 45;

    strncpy(g_devices[1].device_id, "DEV-002", 31);
    strncpy(g_devices[1].ip,        "127.0.0.1", 31);
    g_devices[1].port    = 9002;
    g_devices[1].online  = 1;
    g_devices[1].cpu     = 72;
    g_devices[1].ram     = 85;
    g_devices[1].storage = 30;

    strncpy(g_devices[2].device_id, "DEV-003", 31);
    strncpy(g_devices[2].ip,        "127.0.0.1", 31);
    g_devices[2].port    = 9003;
    g_devices[2].online  = 0;
    g_devices[2].cpu     = 0;
    g_devices[2].ram     = 0;
    g_devices[2].storage = 70;

    g_device_count = 3;
}

void monitor_devices() {
    if (strcmp(g_logged_role, "student") == 0) {
        printf("  [!] Access denied.\n");
        return;
    }

    print_header("Device Monitor");
    printf("  %-10s %-16s %-6s %-10s %-6s %-6s %-8s\n",
           "Device-ID", "IP", "Port", "Status", "CPU%", "RAM%", "Storage%");
    print_line();

    pthread_mutex_lock(&g_mutex_devices);
    int i;
    for (i = 0; i < g_device_count; i++) {
        printf("  %-10s %-16s %-6d %-10s %-6d %-6d %-8d\n",
               g_devices[i].device_id,
               g_devices[i].ip,
               g_devices[i].port,
               g_devices[i].online ? "Online" : "Offline",
               g_devices[i].cpu,
               g_devices[i].ram,
               g_devices[i].storage);

        if (g_devices[i].online && g_devices[i].cpu > 90) {
            printf("  [ALERT] %s: CPU usage critical (%d%%)!\n",
                   g_devices[i].device_id, g_devices[i].cpu);
        }
        if (g_devices[i].online && g_devices[i].ram > 90) {
            printf("  [ALERT] %s: RAM usage critical (%d%%)!\n",
                   g_devices[i].device_id, g_devices[i].ram);
        }
    }
    pthread_mutex_unlock(&g_mutex_devices);
}

void register_device() {
    if (strcmp(g_logged_role, "admin") != 0) {
        printf("  [!] Access denied. Admin only.\n");
        return;
    }

    pthread_mutex_lock(&g_mutex_devices);
    if (g_device_count >= MAX_DEVICES) {
        pthread_mutex_unlock(&g_mutex_devices);
        printf("  [!] Device table full.\n");
        return;
    }
    pthread_mutex_unlock(&g_mutex_devices);

    print_header("Register New Device");
    char tmp_id[32], tmp_ip[32];
    int  tmp_port;

    printf("  Device-ID : "); fflush(stdout);
    fgets(tmp_id, 32, stdin);
    tmp_id[strcspn(tmp_id, "\n")] = '\0';

    printf("  IP        : "); fflush(stdout);
    fgets(tmp_ip, 32, stdin);
    tmp_ip[strcspn(tmp_ip, "\n")] = '\0';

    printf("  Port      : "); fflush(stdout);
    scanf("%d", &tmp_port);
    getchar();

    pthread_mutex_lock(&g_mutex_devices);
    strncpy(g_devices[g_device_count].device_id, tmp_id, 31);
    strncpy(g_devices[g_device_count].ip,        tmp_ip, 31);
    g_devices[g_device_count].port    = tmp_port;
    g_devices[g_device_count].online  = 1;
    g_devices[g_device_count].cpu     = 0;
    g_devices[g_device_count].ram     = 0;
    g_devices[g_device_count].storage = 0;
    g_device_count++;
    pthread_mutex_unlock(&g_mutex_devices);

    printf("  [OK] Device registered and joined the P2P network.\n");

    char msg[BUFFER_SIZE];
    snprintf(msg, BUFFER_SIZE - 1, "NEW_DEVICE|%s", tmp_id);
    broadcast_to_peers(msg);
}

/* ─── Module 4: File Sharing ──────────────────────────────────── */

void upload_file() {
    pthread_mutex_lock(&g_mutex_files);
    if (g_file_count >= MAX_FILES) {
        pthread_mutex_unlock(&g_mutex_files);
        printf("  [!] File table full.\n");
        return;
    }
    pthread_mutex_unlock(&g_mutex_files);

    print_header("Upload File (P2P)");
    char tmp_name[128], tmp_perm[16];
    long tmp_size;

    printf("  Filename               : "); fflush(stdout);
    fgets(tmp_name, 128, stdin);
    tmp_name[strcspn(tmp_name, "\n")] = '\0';

    printf("  Permission (private/shared/public): "); fflush(stdout);
    fgets(tmp_perm, 16, stdin);
    tmp_perm[strcspn(tmp_perm, "\n")] = '\0';

    printf("  File size (bytes)      : "); fflush(stdout);
    scanf("%ld", &tmp_size);
    getchar();

    pthread_mutex_lock(&g_mutex_files);
    FileEntry *f = &g_files[g_file_count];
    snprintf(f->file_id, 31, "FILE-%04d", g_file_count + 1);
    strncpy(f->filename,   tmp_name, 127);
    strncpy(f->permission, tmp_perm,  15);
    strncpy(f->owner, g_logged_user,  63);
    f->size = tmp_size;
    g_file_count++;
    pthread_mutex_unlock(&g_mutex_files);

    printf("  [OK] File '%s' uploaded. ID: %s\n", f->filename, f->file_id);
    printf("  [P2P] Distributing metadata to peers...\n");

    char msg[BUFFER_SIZE];
    snprintf(msg, BUFFER_SIZE - 1, "FILE_META|%s|%s|%s|%s",
             f->file_id, f->filename, f->owner, f->permission);
    broadcast_to_peers(msg);
}

void download_file() {
    print_header("Download File");

    printf("  File ID to download: "); fflush(stdout);
    char fid[32];
    fgets(fid, sizeof(fid), stdin);
    fid[strcspn(fid, "\n")] = '\0';

    pthread_mutex_lock(&g_mutex_files);
    int i;
    for (i = 0; i < g_file_count; i++) {
        if (strcmp(g_files[i].file_id, fid) == 0) {
            if (strcmp(g_files[i].permission, "private") == 0 &&
                strcmp(g_files[i].owner, g_logged_user) != 0 &&
                strcmp(g_logged_role, "admin") != 0) {
                pthread_mutex_unlock(&g_mutex_files);
                printf("  [!] Access denied. File is private.\n");
                return;
            }
            printf("  [OK] Downloading '%s' (%ld bytes) from P2P network...\n",
                   g_files[i].filename, g_files[i].size);
            pthread_mutex_unlock(&g_mutex_files);
            printf("  [OK] Download complete.\n");
            return;
        }
    }
    pthread_mutex_unlock(&g_mutex_files);
    printf("  [!] File ID not found. Querying peers...\n");
    char msg[BUFFER_SIZE];
    snprintf(msg, BUFFER_SIZE - 1, "SEARCH_FILE|%s", fid);
    broadcast_to_peers(msg);
}

void list_files() {
    print_header("Available Files");
    pthread_mutex_lock(&g_mutex_files);
    if (g_file_count == 0) {
        pthread_mutex_unlock(&g_mutex_files);
        printf("  No files available.\n");
        return;
    }
    printf("  %-10s %-30s %-20s %-10s %-10s\n",
           "File-ID", "Filename", "Owner", "Permission", "Size(B)");
    print_line();
    int i;
    for (i = 0; i < g_file_count; i++) {
        if (strcmp(g_files[i].permission, "private") == 0 &&
            strcmp(g_files[i].owner, g_logged_user) != 0 &&
            strcmp(g_logged_role, "admin") != 0) {
            continue;
        }
        printf("  %-10s %-30s %-20s %-10s %-10ld\n",
               g_files[i].file_id,
               g_files[i].filename,
               g_files[i].owner,
               g_files[i].permission,
               g_files[i].size);
    }
    pthread_mutex_unlock(&g_mutex_files);
}

void search_files() {
    print_header("Search Files");
    printf("  Search keyword: "); fflush(stdout);
    char keyword[64];
    fgets(keyword, sizeof(keyword), stdin);
    keyword[strcspn(keyword, "\n")] = '\0';

    printf("  Results:\n");
    int found = 0;
    pthread_mutex_lock(&g_mutex_files);
    int i;
    for (i = 0; i < g_file_count; i++) {
        if (strstr(g_files[i].filename, keyword) != NULL) {
            if (strcmp(g_files[i].permission, "private") == 0 &&
                strcmp(g_files[i].owner, g_logged_user) != 0 &&
                strcmp(g_logged_role, "admin") != 0) {
                continue;
            }
            printf("  [%s] %s  (owner: %s, %s, %ld B)\n",
                   g_files[i].file_id,
                   g_files[i].filename,
                   g_files[i].owner,
                   g_files[i].permission,
                   g_files[i].size);
            found++;
        }
    }
    pthread_mutex_unlock(&g_mutex_files);
    if (found == 0) printf("  No matching files found locally.\n");
}

/* ─── Module 5: Experiment Scheduling ─────────────────────────── */

void create_experiment() {
    if (strcmp(g_logged_role, "student") == 0) {
        printf("  [!] Access denied.\n");
        return;
    }

    pthread_mutex_lock(&g_mutex_exps);
    if (g_exp_count >= MAX_FILES) {
        pthread_mutex_unlock(&g_mutex_exps);
        printf("  [!] Experiment table full.\n");
        return;
    }
    pthread_mutex_unlock(&g_mutex_exps);

    print_header("Create Experiment");
    char tmp_title[128], tmp_student[64], tmp_dev[32], tmp_time[32];

    printf("  Experiment Title  : "); fflush(stdout);
    fgets(tmp_title, 128, stdin);
    tmp_title[strcspn(tmp_title, "\n")] = '\0';

    printf("  Assign to Student : "); fflush(stdout);
    fgets(tmp_student, 64, stdin);
    tmp_student[strcspn(tmp_student, "\n")] = '\0';

    printf("  Device-ID         : "); fflush(stdout);
    fgets(tmp_dev, 32, stdin);
    tmp_dev[strcspn(tmp_dev, "\n")] = '\0';

    printf("  Scheduled Time    : "); fflush(stdout);
    fgets(tmp_time, 32, stdin);
    tmp_time[strcspn(tmp_time, "\n")] = '\0';

    pthread_mutex_lock(&g_mutex_exps);
    Experiment *e = &g_experiments[g_exp_count];
    snprintf(e->exp_id, 31, "EXP-%04d", g_exp_count + 1);
    strncpy(e->title,          tmp_title,   127);
    strncpy(e->student,        tmp_student,  63);
    strncpy(e->device_id,      tmp_dev,      31);
    strncpy(e->scheduled_time, tmp_time,     31);
    strncpy(e->result, "Pending", 255);
    e->done = 0;
    g_exp_count++;
    pthread_mutex_unlock(&g_mutex_exps);

    printf("  [OK] Experiment '%s' created. ID: %s\n", e->title, e->exp_id);
    printf("  [OK] Reminder will be sent to student: %s\n", e->student);
}

void view_calendar() {
    print_header("Experiment Calendar");
    pthread_mutex_lock(&g_mutex_exps);
    if (g_exp_count == 0) {
        pthread_mutex_unlock(&g_mutex_exps);
        printf("  No experiments scheduled.\n");
        return;
    }
    printf("  %-10s %-30s %-20s %-12s %-12s %-10s\n",
           "Exp-ID", "Title", "Student", "Device", "Time", "Status");
    print_line();
    int i;
    for (i = 0; i < g_exp_count; i++) {
        if (strcmp(g_logged_role, "student") == 0 &&
            strcmp(g_experiments[i].student, g_logged_user) != 0) {
            continue;
        }
        printf("  %-10s %-30s %-20s %-12s %-12s %-10s\n",
               g_experiments[i].exp_id,
               g_experiments[i].title,
               g_experiments[i].student,
               g_experiments[i].device_id,
               g_experiments[i].scheduled_time,
               g_experiments[i].done ? "Done" : "Pending");
    }
    pthread_mutex_unlock(&g_mutex_exps);
}

void record_result() {
    print_header("Record Experiment Result");
    printf("  Experiment ID: "); fflush(stdout);
    char eid[32];
    fgets(eid, sizeof(eid), stdin);
    eid[strcspn(eid, "\n")] = '\0';

    char tmp_result[256];
    printf("  Result: "); fflush(stdout);
    fgets(tmp_result, 256, stdin);
    tmp_result[strcspn(tmp_result, "\n")] = '\0';

    pthread_mutex_lock(&g_mutex_exps);
    int i;
    for (i = 0; i < g_exp_count; i++) {
        if (strcmp(g_experiments[i].exp_id, eid) == 0) {
            strncpy(g_experiments[i].result, tmp_result, 255);
            g_experiments[i].done = 1;
            pthread_mutex_unlock(&g_mutex_exps);
            printf("  [OK] Result saved for '%s'.\n", g_experiments[i].title);
            return;
        }
    }
    pthread_mutex_unlock(&g_mutex_exps);
    printf("  [!] Experiment ID not found.\n");
}

/* ─── Module 6: Reports & Dashboard ───────────────────────────── */

void show_dashboard() {
    print_header("Dashboard — Lab Overview");

    pthread_mutex_lock(&g_mutex_devices);
    int online = 0, offline = 0, i;
    for (i = 0; i < g_device_count; i++) {
        if (g_devices[i].online) online++; else offline++;
    }
    pthread_mutex_unlock(&g_mutex_devices);

    pthread_mutex_lock(&g_mutex_exps);
    int done_exp = 0;
    for (i = 0; i < g_exp_count; i++) {
        if (g_experiments[i].done) done_exp++;
    }
    int total_exp = g_exp_count;
    pthread_mutex_unlock(&g_mutex_exps);

    pthread_mutex_lock(&g_mutex_peers);
    int total_peers = g_peer_count;
    pthread_mutex_unlock(&g_mutex_peers);

    pthread_mutex_lock(&g_mutex_files);
    int total_files = g_file_count;
    pthread_mutex_unlock(&g_mutex_files);

    pthread_mutex_lock(&g_mutex_users);
    int total_users = g_user_count;
    pthread_mutex_unlock(&g_mutex_users);

    printf("  Devices Online   : %d / %d\n", online, online + offline);
    printf("  Devices Offline  : %d\n", offline);
    printf("  Known Peers      : %d\n", total_peers);
    printf("  Total Files      : %d\n", total_files);
    printf("  Total Users      : %d\n", total_users);
    printf("  Experiments      : %d total, %d done\n", total_exp, done_exp);
    print_line();

    pthread_mutex_lock(&g_mutex_devices);
    for (i = 0; i < g_device_count; i++) {
        if (g_devices[i].online && g_devices[i].cpu > 80) {
            printf("  [ALERT] %s CPU at %d%%\n",
                   g_devices[i].device_id, g_devices[i].cpu);
        }
        if (!g_devices[i].online) {
            printf("  [ALERT] %s is Offline!\n", g_devices[i].device_id);
        }
    }
    pthread_mutex_unlock(&g_mutex_devices);
}

void generate_report() {
    if (strcmp(g_logged_role, "student") == 0) {
        printf("  [!] Access denied.\n");
        return;
    }

    print_header("Usage Report");
    int i;

    printf("  === Device Usage ===\n");
    pthread_mutex_lock(&g_mutex_devices);
    for (i = 0; i < g_device_count; i++) {
        printf("  %s | CPU:%3d%% | RAM:%3d%% | Storage:%3d%% | %s\n",
               g_devices[i].device_id,
               g_devices[i].cpu,
               g_devices[i].ram,
               g_devices[i].storage,
               g_devices[i].online ? "Online" : "Offline");
    }
    pthread_mutex_unlock(&g_mutex_devices);

    printf("\n  === Experiments ===\n");
    pthread_mutex_lock(&g_mutex_exps);
    for (i = 0; i < g_exp_count; i++) {
        printf("  %s | %s | %s | %s\n",
               g_experiments[i].exp_id,
               g_experiments[i].title,
               g_experiments[i].student,
               g_experiments[i].done ? "Done" : "Pending");
    }
    pthread_mutex_unlock(&g_mutex_exps);

    printf("\n  === File Summary ===\n");
    pthread_mutex_lock(&g_mutex_files);
    for (i = 0; i < g_file_count; i++) {
        printf("  %s | %s | %s | %s | %ld B\n",
               g_files[i].file_id,
               g_files[i].filename,
               g_files[i].owner,
               g_files[i].permission,
               g_files[i].size);
    }
    pthread_mutex_unlock(&g_mutex_files);
}

/* ─── Module 7: P2P Server (handle incoming messages) ─────────── */

void handle_peer_message(int client_fd, struct sockaddr_in client_addr) {
    char buffer[BUFFER_SIZE];
    memset(buffer, 0, BUFFER_SIZE);

    ssize_t n = recv(client_fd, buffer, BUFFER_SIZE - 1, 0);
    if (n <= 0) {
        close(client_fd);
        return;
    }
    buffer[n] = '\0';

    /* parse command */
    char reply[BUFFER_SIZE];
    memset(reply, 0, BUFFER_SIZE);

    if (strncmp(buffer, "HELLO|", 6) == 0) {
        /* HELLO|node_id|ip|port */
        char nid[32], nip[32];
        int  nport;
        sscanf(buffer + 6, "%31[^|]|%31[^|]|%d", nid, nip, &nport);
        register_peer(nid, nip, nport);
        snprintf(reply, BUFFER_SIZE - 1, "ACK|HELLO|%s", g_node_id);

    } else if (strncmp(buffer, "FILE_META|", 10) == 0) {
        /* FILE_META|id|name|owner|permission */
        if (g_file_count < MAX_FILES) {
            FileEntry *f = &g_files[g_file_count];
            sscanf(buffer + 10, "%31[^|]|%127[^|]|%63[^|]|%15s",
                   f->file_id, f->filename, f->owner, f->permission);
            f->size = 0;
            g_file_count++;
        }
        snprintf(reply, BUFFER_SIZE - 1, "ACK|FILE_META");

    } else if (strncmp(buffer, "SEARCH_FILE|", 12) == 0) {
        char fid[32];
        strncpy(fid, buffer + 12, 31);
        int i, found = 0;
        for (i = 0; i < g_file_count; i++) {
            if (strcmp(g_files[i].file_id, fid) == 0) {
                snprintf(reply, BUFFER_SIZE - 1, "FILE_FOUND|%s|%s",
                         g_files[i].file_id, g_files[i].filename);
                found = 1;
                break;
            }
        }
        if (!found) snprintf(reply, BUFFER_SIZE - 1, "FILE_NOT_FOUND");

    } else if (strncmp(buffer, "NEW_DEVICE|", 11) == 0) {
        snprintf(reply, BUFFER_SIZE - 1, "ACK|NEW_DEVICE");

    } else {
        snprintf(reply, BUFFER_SIZE - 1, "UNKNOWN_CMD");
    }

    send(client_fd, reply, strlen(reply), 0);
    close(client_fd);
}

/* ─── Thread arg for each incoming peer connection ────────────── */

typedef struct {
    int                client_fd;
    struct sockaddr_in client_addr;
} PeerConnArg;

void *thread_handle_peer(void *arg) {
    PeerConnArg *a = (PeerConnArg *)arg;
    handle_peer_message(a->client_fd, a->client_addr);
    free(a);
    return NULL;
}

/* ─── P2P Server: listener thread ────────────────────────────── */

void *thread_p2p_listener(void *arg) {
    (void)arg;

    int server_fd;
    struct sockaddr_in server_addr, client_addr;
    socklen_t client_len;

    server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) {
        perror("[listener] socket failed");
        return NULL;
    }

    int opt = 1;
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family      = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port        = htons(g_my_port);

    if (bind(server_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
        perror("[listener] bind failed");
        close(server_fd);
        return NULL;
    }

    if (listen(server_fd, 5) < 0) {
        perror("[listener] listen failed");
        close(server_fd);
        return NULL;
    }

    while (1) {
        client_len = sizeof(client_addr);
        int client_fd = accept(server_fd,
                               (struct sockaddr *)&client_addr,
                               &client_len);
        if (client_fd < 0) continue;

        /* spawn a thread per connection */
        PeerConnArg *a = malloc(sizeof(PeerConnArg));
        if (a == NULL) {
            close(client_fd);
            continue;
        }
        a->client_fd   = client_fd;
        a->client_addr = client_addr;

        pthread_t tid;
        if (pthread_create(&tid, NULL, thread_handle_peer, a) != 0) {
            perror("[listener] pthread_create failed");
            close(client_fd);
            free(a);
        } else {
            pthread_detach(tid);
        }
    }

    close(server_fd);
    return NULL;
}

void start_p2p_listener() {
    pthread_t tid;
    if (pthread_create(&tid, NULL, thread_p2p_listener, NULL) != 0) {
        perror("pthread_create failed");
        return;
    }
    pthread_detach(tid);
    printf("  [P2P] Listener thread started on port %d\n", g_my_port);
}

/* ─── Menus ───────────────────────────────────────────────────── */

void menu_files() {
    int choice;
    while (1) {
        print_header("File Manager");
        printf("  1. Upload File\n");
        printf("  2. Download File\n");
        printf("  3. List Files\n");
        printf("  4. Search Files\n");
        printf("  5. Back\n");
        print_line();
        printf("  Choice: "); fflush(stdout);
        scanf("%d", &choice); getchar();

        if (choice == 1) upload_file();
        else if (choice == 2) download_file();
        else if (choice == 3) list_files();
        else if (choice == 4) search_files();
        else break;

        printf("\n  Press Enter to continue..."); fflush(stdout);
        getchar();
    }
}

void menu_experiments() {
    int choice;
    while (1) {
        print_header("Experiment Scheduler");
        printf("  1. Create Experiment\n");
        printf("  2. View Calendar\n");
        printf("  3. Record Result\n");
        printf("  4. Back\n");
        print_line();
        printf("  Choice: "); fflush(stdout);
        scanf("%d", &choice); getchar();

        if (choice == 1) create_experiment();
        else if (choice == 2) view_calendar();
        else if (choice == 3) record_result();
        else break;

        printf("\n  Press Enter to continue..."); fflush(stdout);
        getchar();
    }
}

void menu_devices() {
    int choice;
    while (1) {
        print_header("Device Management");
        printf("  1. Monitor Devices\n");
        printf("  2. Register New Device\n");
        printf("  3. Back\n");
        print_line();
        printf("  Choice: "); fflush(stdout);
        scanf("%d", &choice); getchar();

        if (choice == 1) monitor_devices();
        else if (choice == 2) register_device();
        else break;

        printf("\n  Press Enter to continue..."); fflush(stdout);
        getchar();
    }
}

void menu_network() {
    int choice;
    while (1) {
        print_header("P2P Network");
        printf("  1. Show Peers\n");
        printf("  2. Discover / Add Peer\n");
        printf("  3. Broadcast Message\n");
        printf("  4. Back\n");
        print_line();
        printf("  Choice: "); fflush(stdout);
        scanf("%d", &choice); getchar();

        if (choice == 1) {
            show_peers();
        } else if (choice == 2) {
            discover_peers();
        } else if (choice == 3) {
            printf("  Message to broadcast: "); fflush(stdout);
            char msg[BUFFER_SIZE];
            fgets(msg, BUFFER_SIZE, stdin);
            msg[strcspn(msg, "\n")] = '\0';
            broadcast_to_peers(msg);
        } else break;

        printf("\n  Press Enter to continue..."); fflush(stdout);
        getchar();
    }
}

void main_menu() {
    int choice;
    while (1) {
        clear_screen();
        show_dashboard();
        printf("\n");
        printf("  1.  Dashboard\n");
        printf("  2.  Device Management\n");
        printf("  3.  File Manager\n");
        printf("  4.  Experiment Scheduler\n");
        printf("  5.  P2P Network\n");
        printf("  6.  User Management\n");
        printf("  7.  Usage Report\n");
        printf("  8.  Logout\n");
        print_line();
        printf("  Choice: "); fflush(stdout);
        scanf("%d", &choice); getchar();

        if      (choice == 1) { show_dashboard(); printf("\n  Press Enter..."); fflush(stdout); getchar(); }
        else if (choice == 2) menu_devices();
        else if (choice == 3) menu_files();
        else if (choice == 4) menu_experiments();
        else if (choice == 5) menu_network();
        else if (choice == 6) manage_users();
        else if (choice == 7) { generate_report(); printf("\n  Press Enter..."); fflush(stdout); getchar(); }
        else if (choice == 8) {
            printf("  [OK] Logged out.\n");
            break;
        }
    }
}

/* ─── Entry Point ─────────────────────────────────────────────── */

int main(int argc, char *argv[]) {
    if (argc != 3) {
        fprintf(stderr, "Usage: %s <node-id> <port>\n", argv[0]);
        fprintf(stderr, "  Example: %s NODE-A 8001\n", argv[0]);
        return 1;
    }

    strncpy(g_node_id, argv[1], 31);
    g_my_port = atoi(argv[2]);
    strncpy(g_my_ip, "127.0.0.1", 31);

    seed_default_users();
    seed_devices();

    printf("[Smart Lab] Node '%s' starting on port %d...\n", g_node_id, g_my_port);
    start_p2p_listener();
    sleep(1); /* give listener time to bind */

    while (1) {
        if (!login()) {
            printf("[!] Too many failed attempts. Exiting.\n");
            return 1;
        }
        main_menu();

        printf("  Login again? (y/n): "); fflush(stdout);
        char c[4];
        fgets(c, sizeof(c), stdin);
        if (c[0] != 'y' && c[0] != 'Y') break;
    }

    printf("[Smart Lab] Node '%s' shutting down.\n", g_node_id);
    return 0;
}
