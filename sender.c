/************************************************************************
 * Adapted from a course at Boston University for use in CPSC 317 at UBC
 *
 *
 * The interfaces for the STCP sender (you get to implement them), and a
 * simple application-level routine to drive the sender.
 *
 * This routine reads the data to be transferred over the connection
 * from a file specified and invokes the STCP send functionality to
 * deliver the packets as an ordered sequence of datagrams.
 *
 * Version 2.0
 *
 *
 *************************************************************************/


#include <assert.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <sys/file.h>

#include "stcp.h"

#define STCP_SUCCESS 1
#define STCP_ERROR -1

#define SYN_FLAG 0b000000010
#define ACK_FLAG 0b000010000
#define FIN_FLAG 0b000000001

typedef struct {
    int fd;                /* File descriptor for UDP socket */
    char *destination;     /* Destination address */
    int state;             /* Connection state */
    unsigned int seqNo;    /* Sequence number */
    unsigned int ackNo;    /* Acknowledgment number */
    unsigned short windowSize; /* Window size */
    /* YOUR CODE HERE */

} stcp_send_ctrl_blk;
/* ADD ANY EXTRA FUNCTIONS HERE */

int send_packet(stcp_send_ctrl_blk *cb, int flag, unsigned char *data, int len) {
    packet pkt;
    createSegment(&pkt, flag, cb->windowSize, cb->seqNo, cb->ackNo, data, len);
    logLog("init", "send seqNo: %d", cb->seqNo);
    logLog("init", "send ackNo: %d", cb->ackNo);
    htonHdr(pkt.hdr);
    for(int i = 0 ; i < len ; i++){
        pkt.data[sizeof(tcpheader) + i] = data[i];
    }
    pkt.hdr->checksum = ipchecksum(&pkt, pkt.len);
    return send(cb->fd, &pkt, pkt.len, 0);
}

int wait_for_syn_ack(stcp_send_ctrl_blk *cb) {
    unsigned char buffer[STCP_MTU];
    int bytes_received = readWithTimeout(cb->fd, buffer, STCP_INITIAL_TIMEOUT);
    if (bytes_received > 0) {
        tcpheader *hdr = (tcpheader *)buffer;
        ntohHdr(hdr);
        if ((hdr->flags & SYN_FLAG) && (hdr->flags & ACK_FLAG)) {
            cb->ackNo = hdr->seqNo;
            cb->seqNo = hdr->ackNo;
            cb->state = STCP_SENDER_ESTABLISHED;
            cb->windowSize = min(hdr->windowSize, STCP_MAXWIN);
            return 1; // SYN-ACK received
        }
    }
    return 0; // Failure
}

int wait_for_ack(stcp_send_ctrl_blk *cb, unsigned int expected_ack) {
    unsigned char buffer[STCP_MTU];
    int res = readWithTimeout(cb->fd, buffer,STCP_TIME_WAIT_DURATION);
    logLog("init", "bytes received: %d", res);
    if (res > 0) {
        tcpheader *hdr = (tcpheader *)buffer;
        ntohHdr(hdr);
        logLog("init", "ackNo: %d", hdr->ackNo);
        logLog("init", "seqNo: %d", hdr->seqNo);
        logLog("init", "expected: %d", expected_ack);
        if ((hdr->flags & ACK_FLAG) && hdr->ackNo == expected_ack) {
            cb->ackNo = hdr->seqNo;
            cb->seqNo = hdr->ackNo;
            cb->windowSize = min(hdr->windowSize, STCP_MAXWIN);
            return 1; // ACK received
        }
        else return -3;
    }
    return res;
}

int wait_for_fin_ack(stcp_send_ctrl_blk *cb) {
    unsigned char buffer[STCP_MTU];
    int res = readWithTimeout(cb->fd, buffer, STCP_TIME_WAIT_DURATION);
    logLog("init", "bytes received: %d", res);
    if (res > 0) {
        tcpheader *hdr = (tcpheader *)buffer;
        ntohHdr(hdr);
        if ((hdr->flags & FIN_FLAG) && (hdr->flags & ACK_FLAG)) {
            cb->ackNo = hdr->seqNo;
            cb->seqNo = hdr->ackNo;
            cb->state = STCP_SENDER_ESTABLISHED;
            cb->windowSize = min(hdr->windowSize, STCP_MAXWIN);
            logLog("init", "ackNo received: %d", hdr->ackNo);
            logLog("init", "seqNo received: %d", hdr->seqNo);
            return 1; // SYN-ACK received
        }
    }

    return res; // Failure
}

/*
 * Send STCP. This routine is to send all the data (len bytes).  If more
 * than MSS bytes are to be sent, the routine breaks the data into multiple
 * packets. It will keep sending data until the send window is full or all
 * the data has been sent. At which point it reads data from the network to,
 * hopefully, get the ACKs that open the window. You will need to be careful
 * about timing your packets and dealing with the last piece of data.
 *
 * Your sender program will spend almost all of its time in either this
 * function or in tcp_close().  All input processing (you can use the
 * function readWithTimeout() defined in stcp.c to receive segments) is done
 * as a side effect of the work of this function (and stcp_close()).
 *
 * The function returns STCP_SUCCESS on success, or STCP_ERROR on error.
 */
int stcp_send(stcp_send_ctrl_blk *stcp_CB, unsigned char* data, int length) {

    if (stcp_CB->state != STCP_SENDER_ESTABLISHED) {
        logLog("error", "Attempting to send data on an unestablished connection");
        return STCP_ERROR;
    }

    int bytes_sent = 0;
    while (bytes_sent < length) {
        int chunk_size = (length - bytes_sent) > STCP_MSS ? STCP_MSS : (length - bytes_sent);
        unsigned int expected_ack = stcp_CB->seqNo + chunk_size;

        if (send_packet(stcp_CB, ACK_FLAG, &data[bytes_sent], chunk_size) < 0) {
            logLog("error", "Failed to send data packet");
            return STCP_ERROR;
        }
        logLog("init", "Data Send Successfully");
        int res = wait_for_ack(stcp_CB, expected_ack);
        while (res != 1) {
            if(res == -4)return STCP_ERROR;
            logLog("init", "try again");
            send_packet(stcp_CB, ACK_FLAG, &data[bytes_sent], chunk_size);
            res = wait_for_ack(stcp_CB, expected_ack);
        }
        if(res == STCP_READ_PERMANENT_FAILURE){
            logLog("error", "Failed to wait for ack packet");
        }
        logLog("init", "ACK received from receiver");
        bytes_sent += chunk_size;
        stcp_CB->seqNo = expected_ack;
    }
    return STCP_SUCCESS;
}




/*
 * Open the sender side of the STCP connection. Returns the pointer to
 * a newly allocated control block containing the basic information
 * about the connection. Returns NULL if an error happened.
 *
 * If you use udp_open() it will use connect() on the UDP socket
 * then all packets then sent and received on the given file
 * descriptor go to and are received from the specified host. Reads
 * and writes are still completed in a datagram unit size, but the
 * application does not have to do the multiplexing and
 * demultiplexing. This greatly simplifies things but restricts the
 * number of "connections" to the number of file descriptors and isn't
 * very good for a pure request response protocol like DNS where there
 * is no long term relationship between the client and server.
 */
stcp_send_ctrl_blk * stcp_open(char *destination, int sendersPort,
                             int receiversPort) {

    logLog("init", "Sending from port %d to <%s, %d>", sendersPort, destination, receiversPort);
    // Since I am the sender, the destination and receiversPort name the other side
    int fd = udp_open(destination, receiversPort, sendersPort);
    (void) fd;
    
    /* YOUR CODE HERE */
    if (fd < 0) {
        logLog("init", "failed to connect");
        return NULL;
    }
    // Allocate memory for the control block
    stcp_send_ctrl_blk *ctrl_blk = (stcp_send_ctrl_blk *)malloc(sizeof(stcp_send_ctrl_blk));
    if (!ctrl_blk) {
        logLog("init", "Memory allocation for control block failed");
        return NULL;
    }

    // Initialize control block fields
    ctrl_blk->fd = fd; // Store the file descriptor
    ctrl_blk->destination = strdup(destination); // Duplicate destination string
    ctrl_blk->state = STCP_SENDER_SYN_SENT; 
    ctrl_blk->windowSize = STCP_MAXWIN;
    ctrl_blk->seqNo = rand() % (STCP_MAXWIN + 1);
    ctrl_blk->ackNo = rand() % (STCP_MAXWIN + 1);
    send_packet(ctrl_blk, SYN_FLAG, NULL, 0);
    int res = wait_for_syn_ack(ctrl_blk);
    while (res != 1) {
        if(res == -4)return NULL;
        logLog("init", "try to initialize again");
        send_packet(ctrl_blk, SYN_FLAG, NULL, 0);
        res = wait_for_syn_ack(ctrl_blk);
    }
    logLog("init", "STCP connection established successfully");
    return ctrl_blk;
}


/*
 * Make sure all the outstanding data has been transmitted and
 * acknowledged, and then initiate closing the connection. This
 * function is also responsible for freeing and closing all necessary
 * structures that were not previously freed, including the control
 * block itself.
 *
 * Returns STCP_SUCCESS on success or STCP_ERROR on error.
 */
int stcp_close(stcp_send_ctrl_blk *cb) {
    /* YOUR CODE HERE */
    logLog("init", "Closing STCP connection");
    
    // Send FIN packet
    if (send_packet(cb, FIN_FLAG, NULL, 0) < 0) {
        logLog("error", "Failed to send FIN packet");
        return STCP_ERROR;
    }
    int res = wait_for_fin_ack(cb);
    while (res != 1) {
        if(res == -4)return STCP_ERROR;
        logLog("init", "try to close again");
        send_packet(cb, FIN_FLAG, NULL, 0);
        usleep(2000);
        res = wait_for_fin_ack(cb);
    }
    // while (!wait_for_fin_ack(cb)) {
    //     send_packet(cb, FIN_FLAG, NULL, 0);
    // }
    logLog("init", "FIN ACK Received");
    // Free allocated resources
    close(cb->fd);
    free(cb->destination);
    free(cb);
    logLog("success", "STCP connection closed successfully");
    return STCP_SUCCESS;
}
/*
 * Return a port number based on the uid of the caller.  This will
 * with reasonably high probability return a port number different from
 * that chosen for other uses on the undergraduate Linux systems.
 *
 * This port is used if ports are not specified on the command line.
 */
int getDefaultPort() {
    uid_t uid = getuid();
    int port = (uid % (32768 - 512) * 2) + 1024;
    assert(port >= 1024 && port <= 65535 - 1);
    return port;
}

/*
 * This application is to invoke the send-side functionality.
 */
int main(int argc, char **argv) {
    stcp_send_ctrl_blk *cb;

    char *destinationHost;
    int receiversPort, sendersPort;
    char *filename = NULL;
    int file;
    /* You might want to change the size of this buffer to test how your
     * code deals with different packet sizes.
     */
    unsigned char buffer[STCP_MSS];
    int num_read_bytes;

    logConfig("sender", "init,segment,error,failure");
    /* Verify that the arguments are right */
    if (argc > 5 || argc == 1) {
        fprintf(stderr, "usage: sender DestinationIPAddress/Name receiveDataOnPort sendDataToPort filename\n");
        fprintf(stderr, "or   : sender filename\n");
        exit(1);
    }
    if (argc == 2) {
        filename = argv[1];
        argc--;
    }

    // Extract the arguments
    destinationHost = argc > 1 ? argv[1] : "localhost";
    receiversPort = argc > 2 ? atoi(argv[2]) : getDefaultPort();
    sendersPort = argc > 3 ? atoi(argv[3]) : getDefaultPort() + 1;
    if (argc > 4) filename = argv[4];

    /* Open file for transfer */
    file = open(filename, O_RDONLY);
    if (file < 0) {
        logPerror(filename);
        exit(1);
    }

    /*
     * Open connection to destination.  If stcp_open succeeds the
     * control block should be correctly initialized.
     */
    cb = stcp_open(destinationHost, sendersPort, receiversPort);
    if (cb == NULL) {
        /* YOUR CODE HERE */
        logLog("error", "Failed to initialize STCP connection");
        close(file);
        exit(1);
    }

    /* Start to send data in file via STCP to remote receiver. Chop up
     * the file into pieces as large as max packet size and transmit
     * those pieces.
     */
    while (1) {
        num_read_bytes = read(file, buffer, sizeof(buffer));

        /* Break when EOF is reached */
        if (num_read_bytes <= 0)
            break;

        if (stcp_send(cb, buffer, num_read_bytes) == STCP_ERROR) {
            /* YOUR CODE HERE */
            logLog("error", "send process failed, closing connection");
            close(file);
            exit(1);
        }
    }

    /* Close the connection to remote receiver */
    if (stcp_close(cb) == STCP_ERROR) {
        /* YOUR CODE HERE */
        logLog("error", "close failed, closing connection");
        close(file);
        exit(1);
    }

    return 0;
}
