#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <mpi.h>

/*
 * Group number: 01
 *
 * Group members
 *  - Andrea Santarsiero
 *  - Alessandro Tobia Cavalieri
 *  - Hagar Nour Ali Mohamed Barakat
**/


const float min = 0;
const float max = 1000;
const int num_ants = 8 * 1000 * 1000;
const int num_food_sources = 10;
const int num_iterations = 500;


float random_position() {
    return min + (float) (((double) rand() / RAND_MAX) * (max - min));
}


/*
 * Process 0 invokes this function to initialize food sources.
 */
void init_food_sources(float* food_sources) {
    for (int i=0; i<num_food_sources; i++) {
        food_sources[i] = random_position();
    }
}


/*
 * Process 0 invokes this function to initialize the position of ants.
 */
void init_ants(float* ants) {
    for (int i=0; i<num_ants; i++) {
        ants[i] = random_position();
    }
}


float compute_total_forces(float ant_pos, float food_source_pos, float center_colony_pos) {
    float f1, f2;
    f1 = (- ant_pos + food_source_pos) * 0.01;
    f2 = (- ant_pos + center_colony_pos) * 0.012;
    return f1 + f2;
}


float compute_nearest_food_source(float ant_pos, float* food_sources, int num_food_sources){
    float smallest_distance = 1001, closest_food_source = -1;

    for(int i=0; i<num_food_sources; i++){
        if(abs(ant_pos - food_sources[i]) < smallest_distance){
            smallest_distance = abs(ant_pos - food_sources[i]);
            closest_food_source = food_sources[i];
        }
    }

    return closest_food_source;
}


void my_sum(void *invec, void *inoutvec, int *len, MPI_Datatype *datatype) {
    double *in = (double *)invec;
    double *inout = (double *)inoutvec;

    for (int i = 0; i < *len; i++) {
        inout[i] += in[i];
    }
}



int main() {
    MPI_Init(NULL, NULL);

    int rank;
    int num_procs;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &num_procs);

    MPI_Op my_sum_op;
    MPI_Op_create(my_sum, 1, &my_sum_op);

    if (num_ants % num_procs != 0) {
        if (rank == 0) printf("The number of ants must be a multiple of the number of processes.\n");
        MPI_Finalize();
        return 0;
    }

    srand(rank);


    // Allocate space in each process for food sources and ants
    float *food_sources = (float*) malloc(num_food_sources * sizeof(float));
    float *ants;
    if(rank == 0) {
        ants = (float*) malloc(num_ants * sizeof(float));
    }
    else {
        ants = (float*) malloc(num_ants/num_procs * sizeof(float));
    }


    // Process 0 initializes food sources and ants
    if (rank == 0) {
        init_food_sources(food_sources);
        init_ants(ants);
    }


    // Process 0 distributes food sources and ants
    MPI_Bcast(food_sources, num_food_sources, MPI_FLOAT, 0, MPI_COMM_WORLD);
    MPI_Scatter(ants, num_ants/num_procs, MPI_FLOAT, ants, num_ants/num_procs, MPI_FLOAT, 0, MPI_COMM_WORLD);


    // Iterative simulation
    double center = 0, sum = 0, partial_sum = 0;

    for (int iter=0; iter<num_iterations; iter++) {
        sum = 0;
        partial_sum = 0;

        for(int i=0; i<num_ants/num_procs; i++){
            partial_sum += ants[i];
        }

        MPI_Allreduce(&partial_sum, &sum, 1, MPI_DOUBLE, my_sum_op, MPI_COMM_WORLD);
        center = sum / num_ants;

        if (rank == 0) {
            printf("Iteration: %d - Average position: %f\n", iter, center);
        }

        for(int i=0; i<num_ants/num_procs; i++){
            float closest_food_source = compute_nearest_food_source(ants[i], food_sources, num_food_sources);
            ants[i] += compute_total_forces(ants[i], closest_food_source, center);
        }
    }


    // Free memory
    free(food_sources);
    free(ants);
    MPI_Op_free(&my_sum_op);

    MPI_Finalize();
    return 0;
}
