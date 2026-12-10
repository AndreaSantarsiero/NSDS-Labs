#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>


/*
ATTENZIONE: MPI_Probe è bloccante e fa busy waiting. Se non so quanti messaggi riceverò, rischio deadlock

-> uso MPI_Iprobe(..., int *flag, MPI_Status *status)

se il flag è diverso da zero, allora c'è un messaggio pronto da ricevere e status è valido
*/



// The receiver does not know in advance the number of items in the message it will receive (and the source sending them).
// It dynamically gets the number of messages using a probe.
int main(int argc, char** argv) {
    MPI_Init(NULL, NULL);

    int my_rank;
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
    int other_rank = 1 - my_rank;

    
    // Sender
    if (my_rank == 0) {
        int num_items = 10;
        int *msg = (int *) malloc(sizeof(int) * num_items);
        for (int i=0; i<num_items; i++) {
            msg[i] = i;
        }
        MPI_Send(msg, num_items, MPI_INT, other_rank, 0, MPI_COMM_WORLD);
        free(msg);
    }

    // Receiver
    else {
        // check the message info with probe before receiving
        MPI_Status *status = malloc(sizeof(MPI_Status));
        MPI_Probe(MPI_ANY_SOURCE, MPI_ANY_TAG, MPI_COMM_WORLD, status);

        // number of elements in the incoming message
        int count;
        MPI_Get_count(status, MPI_INT, &count);
        int *message = (int *) malloc(sizeof(int) * count);

        // receive from the probed source and tag
        MPI_Recv(message, count, MPI_INT, status->MPI_SOURCE, status->MPI_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

        printf("Process %d received %d items from process %d (tag %d):", my_rank, count, status->MPI_SOURCE, status->MPI_TAG);
        for (int i = 0; i < count; i++) {    
            printf(" %d", message[i]);
        }
        printf("\n");
        
        free(message);
        free(status);
    }
    

    MPI_Finalize();
}
