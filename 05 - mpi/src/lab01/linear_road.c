#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

/*
 * Group number: 01
 *
 * Group members
 *  - Andrea Santarsiero
 *  - Alessandro Tobia Cavalieri
 *  - Hagar Nour Ali Mohamed Barakat
 *
**/


// Set DEBUG 1 if you want car movement to be deterministic
#define DEBUG 0

const int num_segments = 256;

const int num_iterations = 1000;
const int count_every = 10;

const double alpha = 0.5;
const int max_in_per_sec = 10;


// Returns the number of car that enter the first segment at a given iteration.
int create_random_input() {
#if DEBUG
    return 1;
#else
    return rand() % max_in_per_sec;
#endif
}

// Returns 1 if a car needs to move to the next segment at a given iteration, 0 otherwise.
int move_next_segment() {
#if DEBUG
    return 1;
#else
    return ((double) rand() / RAND_MAX) < alpha ? 1 : 0;
#endif
}



int main(int argc, char** argv) { 
    MPI_Init(NULL, NULL);

    int rank;
    int num_procs;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &num_procs);
    srand(time(NULL) + rank);
    

    // define and init variables
    int *segments = (int*) calloc(num_segments, sizeof(int));
    int moving_cars = 0, moving_cars_prec = 0;
    

    // Simulate for num_iterations iterations
    for (int it = 0; it < num_iterations; ++it) {

        // Move cars across segments
        for(int i=0; i < num_segments; i++){
            moving_cars_prec = moving_cars;
            moving_cars = 0;

            for(int j=0; j < segments[i]; j++){
                if(move_next_segment()){
                    moving_cars++;
                }
            }
            
            if(i > 0){
                segments[i - 1] -= moving_cars_prec;
                segments[i] += moving_cars_prec;
            }
        }

        // New cars may enter in the first segment
        if(it % num_procs == rank) {
            segments[0] += create_random_input();
        }

        // Cars may exit from the last segment
        segments[num_segments - 1] -= moving_cars;


        // When needed, compute the overall sum
        if (it % count_every == 0) {
            int global_sum = 0, sum = 0;

            for(int i=0; i<num_segments; i++){
                sum += segments[i];
            }
            MPI_Reduce(&sum, &global_sum, 1, MPI_INT, MPI_SUM, 0, MPI_COMM_WORLD);
            
            if (rank == 0) {
                printf("Iteration: %d, sum: %d\n", it, global_sum);
            }
        }
    }


    // deallocate dynamic variables
    free(segments);
    
    MPI_Finalize();
}
