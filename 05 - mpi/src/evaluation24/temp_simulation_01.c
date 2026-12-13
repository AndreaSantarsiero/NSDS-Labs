#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <math.h>

/*
 * Group number: 01
 *
 * Group members
 *  - Andrea Santarsiero
 *  - Alessandro Tobia Cavalieri
 *  - Hagar Nour Ali Mohamed Barakat
**/


const double L = 100.0;                 // Length of the 1d domain
const int n = 1000;                     // Total number of points
const int iterations_per_round = 1000;  // Number of iterations for each round of simulation
const double allowed_diff = 0.001;      // Stopping condition: maximum allowed difference between values


double initial_condition(double x, double L) {
    return fabs(x - L / 2);
}



int main(int argc, char **argv) {
    MPI_Init(&argc, &argv);

    int rank, size;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    
    // Variables declaration and initialization
    double *initial_temperatures;
    if(rank == 0){
        initial_temperatures = malloc(sizeof(double) * n);
        for(int i=0; i<n; i++){
            initial_temperatures[i] = initial_condition(i, L);
        }
    }
    double *t = malloc(sizeof(double) * (n/size));
    double *local_payload = malloc(sizeof(double) * 2);
    double *global_payload = malloc(sizeof(double) * 2);

    
    // Set initial conditions
    MPI_Scatter(initial_temperatures, n/size, MPI_DOUBLE, t, n/size, MPI_DOUBLE, 0, MPI_COMM_WORLD);


    int round = 0;
    int lastIdx = n/size - 1;
    int rank_prec, rank_next;
    double prec = 0, next = 0;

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


    while (1) {
        // Perform one round of iterations
        round++;

        for (int it = 0; it < iterations_per_round; it++) {
            double temp = 0, temp_prec = 0;

            MPI_Sendrecv(&t[lastIdx], 1, MPI_DOUBLE, rank_next, 0, &prec, 1, MPI_DOUBLE, rank_prec, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
            MPI_Sendrecv(&t[0], 1, MPI_DOUBLE, rank_prec, 1, &next, 1, MPI_DOUBLE, rank_next, 1, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

            for(int i=0; i<(n/size); i++){
                temp_prec = temp;

                if(i == 0){
                    if(rank == 0){
                        temp = (t[i] + t[i+1]) / 2.0;
                    }
                    else{
                        temp = (prec + t[i] + t[i+1]) / 3.0;
                    }
                }
                else if(i == lastIdx){
                    if(rank == size - 1){
                        temp = (t[i-1] + t[i]) / 2.0;
                    }
                    else{
                        temp = (t[i-1] + t[i] + next) / 3.0;
                    }
                }
                else{
                     temp = (t[i-1] + t[i] + t[i+1]) / 3.0;
                }

                if(i > 0){
                    t[i-1] = temp_prec;
                }
            }
            t[lastIdx] = temp;
        }


        // Compute global minimum and maximum
        double global_min, global_max, max_diff;
        double local_min = t[0], local_max = t[0];

        for(int i=1; i < n/size; i++){
            if(t[i] > local_max){
                local_max = t[i];
            }
            if(t[i] < local_min){
                local_min = t[i];
            }
        }

        local_payload[0] = local_max;
        local_payload[1] = - local_min;

        MPI_Allreduce(local_payload, global_payload, 2, MPI_DOUBLE, MPI_MAX, MPI_COMM_WORLD);

        global_max = global_payload[0];
        global_min = - global_payload[1];
        max_diff = global_max - global_min;
        
        if (rank == 0) {
            printf("Round: %d\tMin: %.5f\tMax: %.5f\tDiff: %.5f\n", round, global_min, global_max, max_diff);
        }

        
        // Implement stopping conditions (break)
        if(max_diff <= allowed_diff){
            break;
        }
    }

    
    // Deallocation
    if(rank == 0) {
        free(initial_temperatures);
    }
    free(t);
    free(local_payload);
    free(global_payload);

    MPI_Finalize();
    return 0;
}
