#include <stdio.h>
#include <stdlib.h>
#include <mpi.h>

/*
 * Group number: 01
 *
 * Group members
 *  - Andrea Santarsiero
 *  - Alessandro Tobia Cavalieri
 *  - Hagar Nour Ali Mohamed Barakat
**/


const int N = 256;


// Allocates and initializes matrix
int* generate_matrix() {
    int* A = (int*) malloc(N * N * sizeof(int));
    for (int i = 0; i < N * N; i++) {
        A[i] = rand() % 100;
    }
    return A;
}

// Returns the value at the given row and column
int val(int *A, int r, int c) {
    return A[r * N + c];
}



int main(int argc, char** argv) {
    MPI_Init(&argc, &argv);

    int rank, size;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    if (N % size != 0) {
        if (rank == 0) printf("N must be a multiple of the number of processes.\n");
        MPI_Finalize();
        return 0;
    }


    // ------------------------------------------------------------
    // Generate matrix on rank 0
    // ------------------------------------------------------------
    int* fullA = NULL;
    if(rank == 0){
        fullA = generate_matrix();
    }
    

    // ------------------------------------------------------------
    // Distribute to all processes
    // ------------------------------------------------------------
    int sendcounts[size], displs[size];

    for(int i=0; i<size; i++){
        if(i == 0){
            sendcounts[i] = (size == 1) ? N * (N/size) : N * (N/size + 1);
            displs[i] = 0;
        }
        else if(i == size - 1){
            sendcounts[i] = N*(N/size + 1);
            displs[i] = N*((N/size)*i - 1);
        }
        else{
            sendcounts[i] = N*(N/size + 2);
            displs[i] = N*((N/size)*i - 1);
        }
    }

    int* local = malloc(sizeof(int) * sendcounts[rank]);
    MPI_Scatterv(fullA, sendcounts, displs, MPI_INT, local, sendcounts[rank], MPI_INT, 0, MPI_COMM_WORLD);
    

    // ------------------------------------------------------------
    // Free global matrix
    // ------------------------------------------------------------
    if(rank == 0){
        free(fullA);
    }

    
    // ------------------------------------------------------------
    // Exchange futher information if needed
    // ------------------------------------------------------------
    // Already exchanged everything with MPI_Scatterv


    // ------------------------------------------------------------
    // Compute local minima (excluding GLOBAL borders)
    // ------------------------------------------------------------
    int *local_count = calloc(N/size, sizeof(int));
    int *global_count = NULL;
    if(rank == 0){
        global_count = calloc(N, sizeof(int));
    }

    int firstRow = (rank == 0) ? 0 : 1;

    for (int i = 0; i < N/size; i++) {

        // skip first and last row of the matrix
        int row = (rank * N/size) + i;
        if (row == 0 || row == N-1){
            continue;
        }

        int li = firstRow + i;

        // skip first and last column of the matrix
        for (int j = 1; j < N - 1; j++) {
            int v = val(local, li, j);
            if (v < val(local, li-1, j) && v < val(local, li+1, j) && v < val(local, li, j-1) && v < val(local, li, j+1)){
                local_count[i]++;
            }
        }
    }

    
    // ------------------------------------------------------------
    // Send results to rank 0 and print results on rank 0
    // ------------------------------------------------------------
    MPI_Gather(local_count, N/size, MPI_INT, global_count, N/size, MPI_INT, 0, MPI_COMM_WORLD);
    if(rank == 0){
        for(int i=0; i<N; i++){
            printf("row %d: %d local minimum\n", i, global_count[i]);
        }
    }
    
    
    // ------------------------------------------------------------
    // Free allocated memory
    // ------------------------------------------------------------
    free(local);
    free(local_count);
    if(rank == 0){
        free(global_count);
    }
    

    MPI_Finalize();
    return 0;
}
