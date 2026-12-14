/*
 * Group number: 01
 *
 * Group members
 *  - Andrea Santarsiero
 *  - Alessandro Tobia Cavalieri
 *  - Hagar Nour Ali Mohamed Barakat
**/

#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <float.h>



// Set DEBUG to 1 to obtain a deterministic matrix and check the correctness of your code
#define DEBUG 1

// Size of the matrix (N x N). It must be a multiple of the number of processes
const int N = 256;

// Number of iterations of the simulation
const int num_iterations = 1000;

// The maximum value is reported every report_every iterations
const int report_every = 10;

// Access the value of matrix A (stored in a linear array, row-major format) in row r and column c.
// It works on any array with rows of N elements (also on a portion of the matrix)
#define val(A, r, c) ((A)[(r) * N + (c)])

// ---------------------------------------------------------------------------------------------
// PROVIDED: do not modify
// ---------------------------------------------------------------------------------------------

// Initializes the N x N matrix A: global borders are 0, other values are pseudo-random in [0, 100)
// With DEBUG = 1 all values are 0, except for a single point in the middle of the matrix (1000)
static void generate_matrix(double *A) {
    for (int r = 0; r < N; r++) {
        for (int c = 0; c < N; c++) {
            if (DEBUG) {
                val(A, r, c) = (r == N / 2 && c == N / 2) ? 1000.0 : 0.0;
            } else if (r == 0 || r == N - 1 || c == 0 || c == N - 1) {
                val(A, r, c) = 0.0;
            } else {
                val(A, r, c) = (double) (rand() % 100);
            }
        }
    }
}

// Prints the maximum value of the matrix at a given iteration and its position
// (index is the position in the linear array: row * N + column)
static void print_max(int iteration, double max, int index) {
    printf("Iteration: %d, max: %.6f, position: (%d, %d)\n", iteration, max, index / N, index % N);
}


// ---------------------------------------------------------------------------------------------


void copyArray(double *source, double *destination, int size){
    for(int i=0; i<size; i++){
        destination[i] = source[i];
    }
}



int main(int argc, char **argv) {
    MPI_Init(&argc, &argv);

    int rank, size;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);


    if (N % size != 0) {
        if (rank == 0) {
            fprintf(stderr, "N (%d) must be a multiple of the number of processes (%d)\n", N, size);
        }
        MPI_Abort(MPI_COMM_WORLD, 1);
    }


    // Process 0 allocates and initializes the matrix (use generate_matrix)
    double* fullA = NULL;
    if(rank == 0){
        fullA = malloc(sizeof(double) * N * N);
        generate_matrix(fullA);
    }



    // Distribute the matrix to the processes
    double* local = malloc(sizeof(double) * N*(N/size));
    MPI_Scatter(fullA, N*(N/size), MPI_DOUBLE, local, N*(N/size), MPI_DOUBLE, 0, MPI_COMM_WORLD);


    int rank_prec, rank_next;

    if(rank == 0) {
        rank_prec = MPI_PROC_NULL;
        rank_next = rank + 1;
    } 
    else if(rank == size - 1) {
        rank_prec = rank - 1;
        rank_next = MPI_PROC_NULL;
    }
    else {
        rank_prec = rank - 1;
        rank_next = rank + 1;
    }


    double* local_next = malloc(sizeof(double) * N*(N/size));
    copyArray(local, local_next, N*(N/size));

    double* prec = malloc(sizeof(double) * N);
    double* next = malloc(sizeof(double) * N);


    for (int it = 1; it <= num_iterations; it++) {

        // Implement one iteration of the simulation
        for(int i=0; i<(N/size); i++){

            // skipping update of first and last rows of the matrix
            if((rank == 0 && i == 0) || (rank == size-1 && i == (N/size - 1))){
                continue;
            }

            // skipping update of first and last columns of the matrix
            for(int j=1; j < N-1; j++){
                if(i == 0){
                    local_next[i*N + j] = (prec[j] + val(local, i+1, j) + val(local, i, j-1) + val(local, i, j+1)) / 4.0;
                }
                else if(i == (N/size - 1)){
                    local_next[i*N + j] = (val(local, i-1, j) + next[j] + val(local, i, j-1) + val(local, i, j+1)) / 4.0;
                }
                else{
                    local_next[i*N + j] = (val(local, i-1, j) + val(local, i+1, j) + val(local, i, j-1) + val(local, i, j+1)) / 4.0;
                }
            }
        }
        copyArray(local_next, local, N*(N/size));


        // sendrecv to exchange prec and next between processes
        MPI_Sendrecv(&local[(N/size - 1)*N], N, MPI_DOUBLE, rank_next, 0, prec, N, MPI_DOUBLE, rank_prec, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        MPI_Sendrecv(&local[0], N, MPI_DOUBLE, rank_prec, 1, next, N, MPI_DOUBLE, rank_next, 1, MPI_COMM_WORLD, MPI_STATUS_IGNORE);


        if (it % report_every == 0) {
            // Process 0 reports the maximum value and its position (use print_max)
            double local_payload[2];
            double global_payload[2*(N/size)];
            double global_max = 0;
            int global_max_index = 0;

            local_payload[0] = local[0];
            local_payload[1] = 0;

            for(int i=1; i < N*(N/size); i++){
                if(local[i] > local_payload[0]){
                    local_payload[0] = local[i];
                    local_payload[1] = i + rank*(N/size)*N;
                }
            }

            MPI_Gather(local_payload, 2, MPI_DOUBLE, global_payload, 2, MPI_DOUBLE, 0, MPI_COMM_WORLD);

            if(rank == 0){
                global_max = global_payload[0];
                global_max_index = global_payload[1];

                for(int i=2; i < 2*size; i+=2){
                    if(global_payload[i] > global_max){
                        global_max = global_payload[i];
                        global_max_index = global_payload[i+1];
                    }
                }

                print_max(it, global_max, global_max_index);
            }
        }
    }



    // Free the allocated memory
    if(rank == 0){
        free(fullA);
    }
    free(local);
    free(prec);
    free(next);
    

    MPI_Finalize();
    return 0;
}
