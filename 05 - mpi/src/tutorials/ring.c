#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>



// Send a message in a ring starting from process 0 and increment by one at each hop.
// When the message gets back to process 0, print the number of hops.
int main(int argc, char** argv) {
    MPI_Init(NULL, NULL);

    int my_rank, world_size;
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &world_size);

    int num_hops = 0;
    int source = (my_rank - 1) % world_size;
    int dest = (my_rank + 1) % world_size;


    if(my_rank == 0){
        num_hops++;
        MPI_Send(&num_hops, 1, MPI_INT, dest, 0, MPI_COMM_WORLD);

        MPI_Status *status = malloc(sizeof(MPI_Status));
        MPI_Recv(&num_hops, 1, MPI_INT, source, MPI_ANY_TAG, MPI_COMM_WORLD, status);
    }
    else{
        MPI_Status *status = malloc(sizeof(MPI_Status));
        MPI_Recv(&num_hops, 1, MPI_INT, source, MPI_ANY_TAG, MPI_COMM_WORLD, status);

        num_hops++;
        MPI_Send(&num_hops, 1, MPI_INT, dest, 0, MPI_COMM_WORLD);
    }


    if (my_rank == 0) {
        printf("Final number of hops in process %d: %d\n", my_rank, num_hops);
    }

    MPI_Finalize();
}
