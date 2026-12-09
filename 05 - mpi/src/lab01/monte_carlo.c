#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <mpi.h>



const int num_iter_per_proc = 10 * 1000 * 1000;


int main() {

  // initialization
  MPI_Init(NULL, NULL);
    
  int rank;
  int num_procs;
  int sum;
  int partial_sum = 0;
  
  MPI_Comm_rank(MPI_COMM_WORLD, &rank);
  MPI_Comm_size(MPI_COMM_WORLD, &num_procs);

  srand(time(NULL) + rank);



  // computation
  for (int i = 0; i < num_iter_per_proc; i++) {

    // generate a random point (x, y) in the unit square [0, 1] x [0, 1]
    double x = (double)rand() / RAND_MAX;
    double y = (double)rand() / RAND_MAX;

    // check if the point is inside the unit circle
    if (x*x + y*y <= 1.0) {
      partial_sum++;
    }
  }


  // collect sum from all processes into rank 0
  MPI_Reduce(&partial_sum, &sum, 1, MPI_INT, MPI_SUM, 0, MPI_COMM_WORLD);
  

  // compute and print the final result in rank 0
  if (rank == 0) {
    double pi = (4.0*sum) / (num_iter_per_proc*num_procs);
    printf("Pi = %f\n", pi);
  }

    
  MPI_Finalize();
  return 0;
}
