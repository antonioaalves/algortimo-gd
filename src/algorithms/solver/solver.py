from matplotlib import testing
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
from ortools.sat.python import cp_model
from datetime import datetime, timedelta
from openpyxl import load_workbook
from openpyxl.styles import PatternFill
import logging
from typing import Dict, Any, List, Tuple, Optional, Callable
from base_data_project.log_config import get_logger
from src.configuration_manager.instance import get_config as get_config_manager
import os
import psutil
from src.algorithms.solver.solver_callback import SolutionCallback
from src.algorithms.helpers_algorithm import analyze_optimization_results
from src.algorithms.model_salsa.auxiliar_functions_salsa import get_dummy, type_of_shift


# Get project name and set up logger
project_name = get_config_manager().system.project_name
logger = get_logger(project_name)

DEFAULT_MAX_SOLVER_TIME_SECONDS = 600


def configured_max_solver_time(algorithm_treatment_params: Optional[Dict[str, Any]]) -> int:
    """Read the limit already resolved by the data model. Missing or unusable values use 600."""
    raw_value = DEFAULT_MAX_SOLVER_TIME_SECONDS
    if isinstance(algorithm_treatment_params, dict):
        raw_value = algorithm_treatment_params.get(
            "max_solver_time_in_seconds",
            DEFAULT_MAX_SOLVER_TIME_SECONDS,
        )
    if isinstance(raw_value, bool):
        return DEFAULT_MAX_SOLVER_TIME_SECONDS
    try:
        seconds = int(raw_value)
    except (TypeError, ValueError):
        return DEFAULT_MAX_SOLVER_TIME_SECONDS
    if isinstance(raw_value, float) and not raw_value.is_integer():
        return DEFAULT_MAX_SOLVER_TIME_SECONDS
    if seconds < 1:
        return DEFAULT_MAX_SOLVER_TIME_SECONDS
    return seconds

#----------------------------------------SOLVER-----------------------------------------------------------
def solve(
    posto_id: int,
    model: cp_model.CpModel, 
    days_of_year: List[int], 
    workers: List[int], 
    sundays: List[int],    
    special_days: List[int],
    shift: Dict[Tuple[int, int, str], cp_model.IntVar], 
    shifts: List[str],
    real_working_shift: List[str],
    work_day_hours: Dict[int, Dict[int, int]],
    pessOBJ: Dict[int, int],
    workers_past: List[int],
    h_plus: Dict[int, int],
    contingente_feriados: Dict[int, List[bool]],
    contingente_domingos: Dict[int, List[bool]],
    contingente_vazios: Dict[int, List[bool]],
    contingente_off_days: Dict[int, List[bool]],
    eci_sibling_results_flag: bool,
    period: List[int],
    index_to_date: Dict[int, str],
    dummy_workers: Dict[int, Dict[str, int]],
    worker_with_dummy: Dict[int, tuple[int, int]],
    unique_dates_row: pd.core.series.Series,
    max_time_seconds: int = DEFAULT_MAX_SOLVER_TIME_SECONDS,
    enumerate_all_solutions: bool = False,
    use_phase_saving: bool = True,
    log_search_progress: bool = 0,
    log_callback: Optional[Callable[[str], None]] = None,
    output_filename: str = os.path.join(get_config_manager().paths.get_output_dir(), 'working_schedule'),
    debug_vars: Optional[Dict[str, cp_model.IntVar]] = None,  # Add this parameter
) -> pd.DataFrame:
    """
    Enhanced solver function with comprehensive logging and configurable parameters.
    
    Args:
        model: The CP-SAT model to solve
        days_of_year: List of days to schedule
        workers: List of worker IDs
        special_days: List of special days (holidays, sundays)
        shift: Dictionary mapping (worker, day, shift) to decision variables
        shifts: List of available shift types
        max_time_seconds: Maximum solving time in seconds (default: 600)
        enumerate_all_solutions: Whether to enumerate all solutions (default: False)
        use_phase_saving: Whether to use phase saving (default: True)
        log_search_progress: Whether to log search progress (default: True)
        log_callback: Custom callback for logging (default: None, uses print)
        output_filename: Name of the output Excel file (default: 'worker_schedule.xlsx')
    
    Returns:
        DataFrame containing the worker schedule
        
    Raises:
        ValueError: If input parameters are invalid
        RuntimeError: If solver fails to find a solution
    """
    try:
        logger.info("Starting solver")
        
        # =================================================================
        # 1. VALIDATE INPUT PARAMETERS
        # =================================================================
        logger.info("Validating input parameters")
        
        if not isinstance(model, cp_model.CpModel):
            error_msg = f"model must be a CP-SAT CpModel instance. model: {model}, type: {type(model)}"
            logger.error(error_msg)
            raise ValueError(error_msg)
        
        if not days_of_year or not isinstance(days_of_year, list):
            error_msg = f"days_of_year must be a non-empty list. days_of_year: {days_of_year}, type: {type(days_of_year)}"
            logger.error(error_msg)
            raise ValueError(error_msg)
        
        if not workers or not isinstance(workers, list):
            error_msg = f"workers must be a non-empty list. workers: {workers}, type: {type(workers)}"
            logger.error(error_msg)
            raise ValueError(error_msg)
        
        if not isinstance(special_days, list):
            error_msg = f"special_days must be a list. special_days: {special_days}, type: {type(special_days)}"
            logger.error(error_msg)
            raise ValueError(error_msg)
        
        if not isinstance(shift, dict):
            error_msg = f"shift must be a dictionary. shift: {shift}, type: {type(shift)}"
            logger.error(error_msg)
            raise ValueError(error_msg)
        
        if not shifts or not isinstance(shifts, list):
            error_msg = f"shifts must be a non-empty list. shifts: {shifts}, type: {type(shifts)}"
            logger.error(error_msg)
            raise ValueError(error_msg)
        
        logger.info(f"[OK] Input validation passed:")
        
        # =================================================================
        # 2. CONFIGURE AND CREATE SOLVER
        # =================================================================
        logger.info("Configuring CP-SAT solver")
        
        solver = cp_model.CpSolver()
        logger.info("Starting optimization process...")
        start_time = datetime.now()

        logger.info("=== ABOUT TO SOLVE ===")

        # Use only verified OR-Tools parameters
        solver.parameters.num_search_workers = 8
        solver.parameters.max_time_in_seconds = max_time_seconds

        logger.info(f"  - Days to schedule: {len(days_of_year)} days (from {min(days_of_year)} to {max(days_of_year)})")
        logger.info(f"  - Workers: {len(workers)} workers")
        logger.info(f"  - Special days: {len(special_days)} days")
        logger.info(f"  - Available shifts: {shifts}")
        logger.info(f"  - Decision variables: {len(shift)} variables")
        logger.info(f"  - Max solving time: {solver.parameters.max_time_in_seconds} seconds")

        solver.parameters.log_search_progress = log_search_progress
        solver.parameters.use_phase_saving = use_phase_saving

        # Add performance optimizations
        solver.parameters.cp_model_presolve = True
        # solver.parameters.interleave_search = True
        # solver.parameters.search_branching = cp_model.AUTOMATIC_SEARCH 
        solver.parameters.cp_model_probing_level = 3
        solver.parameters.symmetry_level = 4
        solver.parameters.linearization_level = 2
        testing = False
        if testing == True:
            solver.parameters.random_seed = 42

        logger.info("Attempting solve with verified parameters...")



        # Simple timeout test without fancy threading
        import time
        solve_start = time.time()

        solution_callback = SolutionCallback(logger, shift, workers, days_of_year)


        status = solver.Solve(model, solution_callback)
    

        solve_end = time.time()
        actual_duration = solve_end - solve_start

        logger.info("=== SOLVE COMPLETED ===")
        logger.info(f"Actual solve time: {actual_duration:.2f} seconds")

        end_time = datetime.now()
        solve_duration = (end_time - start_time).total_seconds()

        logger.info(f"Total time: {solve_duration:.2f} seconds")
        logger.info(f"Solver status: {solver.status_name(status)}")
        
        # Log solver statistics
        logger.info(f"Solver statistics:")
        logger.info(f"  - Objective value: {solver.ObjectiveValue() if status in [cp_model.OPTIMAL, cp_model.FEASIBLE] else 'N/A'}")
        logger.info(f"  - Best objective bound: {solver.BestObjectiveBound() if status in [cp_model.OPTIMAL, cp_model.FEASIBLE] else 'N/A'}")
        logger.info(f"  - Number of branches: {solver.NumBranches()}")
        logger.info(f"  - Number of conflicts: {solver.NumConflicts()}")
        logger.info(f"  - Wall time: {solver.WallTime():.2f} seconds")



        # =================================================================
        # 4. VALIDATE SOLUTION STATUS
        # =================================================================
        if status not in [cp_model.OPTIMAL, cp_model.FEASIBLE]:
            error_msg = f"Solver failed to find a solution. Status: {solver.status_name(status)}"
            logger.error(error_msg)
            
            if status == cp_model.INFEASIBLE:
                logger.error("Problem is infeasible - no solution exists with current constraints")
            elif status == cp_model.MODEL_INVALID:
                logger.error("Model is invalid - check constraint definitions")
            elif status == cp_model.UNKNOWN:
                logger.error("Solver timed out or encountered unknown status")
            
            raise RuntimeError(error_msg)
        
        logger.info(f"[OK] Solution found! Status: {solver.status_name(status)}")


        # =================================================================
        # NEW: PRINT COULD_BE_QUALITY_WEEKEND VALUES
        # =================================================================
        if debug_vars:
            logger.info("Printing could_be_quality_weekend values:")
            for var_name, var in debug_vars.items():
                if "could_be_quality_weekend" in var_name:
                    try:
                        var_value = solver.Value(var)
                        logger.info(f"  {var_name} = {var_value}")
                    except Exception as e:
                        logger.warning(f"  Could not get value for {var_name}: {e}")
        else:
            logger.info("No debug variables provided for could_be_quality_weekend")
        
        # =================================================================
        # 5. PROCESS SOLUTION AND CREATE SCHEDULE
        # =================================================================
        logger.info("Processing solution and creating schedule")
        ammount_of_days = len(days_of_year)
        logger.info(f"Processing schedule for {len(workers)} workers across {ammount_of_days} days")
        # Prepare the data for the DataFrame
        table_data = []  # List to store each worker's data as a row
        worker_stats = {}  # Dictionary to track L, LQ, LD counts for each worker

        # Loop through each worker
        processed_workers = 0
        days_of_year_sorted = sorted(days_of_year)
        time_worked_day_shift = {f"time_worked_day_{value}": [-pessOBJ.get((d, value), 0) for d in days_of_year_sorted] for value in real_working_shift}
        special_days_worked = {}
        special_empty_days = {}
        special_off_days = {}
        sun = {}
        compensation_days_off = {}
        feriados_domingos_compensacao = {}

        table_data_past = []  # List to store each worker's data as a row
        for w in workers_past:
            try:
                worker_row = [w]  # Start with the worker's name
                l_count = 0
                lq_count = 0
                ld_count = 0
                special_days_count = 0
                unassigned_days = 0
                special_days_worked[w] = []
                compensation_days_off[w] = []


                logger.info(f"Processing worker {w}")

                for d in days_of_year_sorted:
                    day_assignment = None
                    
                    # Check each shift type for this day
                    for s in shifts:
                        if (w, d, s) in shift and solver.Value(shift[(w, d, s)]) == 1:
                            day_assignment = s
                            break
                    
                    # If no specific assignment found, mark as unassigned
                    if day_assignment is None:
                        day_assignment = '-'
                        unassigned_days += 1
                    
                    worker_row.append(day_assignment)
                    
                    # Count different shift types
                    if day_assignment == 'L':
                        l_count += 1
                    elif day_assignment == 'LQ':
                        lq_count += 1
                    elif day_assignment == 'LD':
                        compensation_days_off[w].append(d)
                        ld_count += 1
                    elif day_assignment in real_working_shift:
                        if d in special_days:
                            special_days_worked[w].append(d)
                            special_days_count += 1
                        if d - 1 <= ammount_of_days:
                            if w in work_day_hours:
                                time_worked_day_shift[f"time_worked_day_{day_assignment}"][d - 1] += work_day_hours[w].get(d, 8)
                            else:
                                time_worked_day_shift[f"time_worked_day_{day_assignment}"][d - 1] += 10
                    elif day_assignment in ['MoT', 'TC']:
                        if d in special_days:
                            special_days_worked[w].append(d)
                            special_days_count += 1
                        if d - 1 <= ammount_of_days:
                            if w in work_day_hours:
                                for s in real_working_shift:
                                    time_worked_day_shift[f"time_worked_day_{s}"][d - 1] += work_day_hours[w].get(d, 8) // 2
                            else:
                                for s in real_working_shift:
                                    time_worked_day_shift[f"time_worked_day_{s}"][d - 1] += 5

                logger.info(f"{w}: days worked: {special_days_worked[w]}"
                            f"\n\t\t\t\t\tcompensation days off: {compensation_days_off[w]}")
                
                # Store statistics for this worker
                worker_stats[w] = {
                    'L_count': l_count,
                    'LQ_count': lq_count,
                    'LD_count': ld_count,
                    'special_days_work': special_days_count,
                    'unassigned_days': unassigned_days
                }
                
                table_data_past.append(worker_row)
                processed_workers += 1
                                    
                logger.debug(f"Past Worker {w} processed: L={l_count}, LQ={lq_count}, LD={ld_count}, "
                    f"Special={special_days_count}, Unassigned={unassigned_days}")
                                    
            except Exception as e:
                logger.error(f"Error processing past worker {w}: {str(e)}")
                continue

        time_worked_day_shift_after = time_worked_day_shift.copy()
        for w in workers:
            try:
                if dummy_workers:
                    if w in dummy_workers:
                        logger.info(f"{w} is a dummy worker, skiping")
                        continue
                    if w in worker_with_dummy:
                        logger.info(f"{w} changes contract  {len(worker_with_dummy[w])} times.")
                worker_row = [w]  # Start with the worker's name
                l_count = 0
                lq_count = 0
                ld_count = 0
                special_days_count = 0
                unassigned_days = 0
                special_days_worked[w] = []
                special_off_days[w] = []
                special_empty_days[w] = []
                sun[w] = []
                compensation_days_off[w] = []

                feriados_domingos_compensacao[w] = {
                    'feriados': {
                        'ld_given' : [],
                        'no_compensation' : [],
                        'worked_before_period' : [],
                    },
                    'domingos': {
                        'ld_given' : [],
                        'no_compensation' : [],
                        'worked_before_period' : []
                    },
                    'vazios': {
                        'ld_given' : [],
                        'no_compensation' : [],
                        'worked_before_period' : []
                    },
                    'folgas': {
                        'ld_given' : [],
                        'no_compensation' : [],
                        'worked_before_period' : []
                    },
                }

                logger.info(f"Processing worker {w}")
                for d in days_of_year_sorted:
                    day_assignment = None
                    temp_w = get_dummy(worker_with_dummy, w, d)
                    # Check each shift type for this day
                    for s in shifts:
                        if (temp_w, d, s) in shift and solver.Value(shift[(temp_w, d, s)]) == 1:
                            day_assignment = s
                            break
                    
                    # If no specific assignment found, mark as unassigned
                    if day_assignment is None:
                        day_assignment = '-'
                        unassigned_days += 1
                    
                    worker_row.append(day_assignment)
                    if day_assignment in ['L', 'LD', 'LQ'] and (d in special_days or d in sundays):
                        special_off_days[w].append(index_to_date[d])
                    if day_assignment == '-' and (d in special_days or d in sundays):
                        special_empty_days[w].append(index_to_date[d])

                    # Count different shift types
                    if day_assignment == 'L':
                        l_count += 1
                    elif day_assignment == 'LQ':
                        lq_count += 1
                    elif day_assignment == 'LD':
                        if period[0] <= d <= period[1]:
                            compensation_days_off[w].append(index_to_date[d])
                            ld_count += 1
                    elif day_assignment in real_working_shift:
                        if 12 <= d <= period[1]:
                            if d in special_days:
                                special_days_worked[w].append(index_to_date[d])
                                special_days_count += 1
                            elif d in sundays:
                                sun[w].append(index_to_date[d])
                        if d - 1 <= ammount_of_days:
                            if w in work_day_hours:
                                time_worked_day_shift_after[f"time_worked_day_{day_assignment}"][d - 1] += work_day_hours[w].get(d, 8)
                            else:
                                time_worked_day_shift[f"time_worked_day_{day_assignment}"][d - 1] += 10
                    elif day_assignment in ['MoT', 'TC']:
                        if d in special_days:
                            special_days_worked[w].append(d)
                            special_days_count += 1
                        if d - 1 <= ammount_of_days:
                            if w in work_day_hours:
                                for s in real_working_shift:
                                    time_worked_day_shift[f"time_worked_day_{s}"][d - 1] += work_day_hours[w].get(d, 8) // 2
                            else:
                                for s in real_working_shift:
                                    time_worked_day_shift[f"time_worked_day_{s}"][d - 1] += 5

                if contingente_feriados:
                    if w in contingente_feriados and len(contingente_feriados[w]) > 0:
                        for (d, comp_day), assignment_var in contingente_feriados[w].items():
                            if solver.Value(assignment_var) == 1:
                                if comp_day > period[1]: 
                                    day = index_to_date.get(comp_day, comp_day)
                                    feriados_domingos_compensacao[w]["feriados"]["no_compensation"].append(index_to_date[d])
                                    if day not in compensation_days_off[w]:
                                        compensation_days_off[w].append(day)
                                else:
                                    if d < period[0]:
                                        feriados_domingos_compensacao[w]["feriados"]["worked_before_period"].append((index_to_date[d], index_to_date[comp_day]))
                                    feriados_domingos_compensacao[w]["feriados"]["ld_given"].append((index_to_date[d], index_to_date[comp_day]))

                if contingente_domingos:
                    if w in contingente_domingos and len(contingente_domingos[w]) > 0:
                        for (d, comp_day), assignment_var in contingente_domingos[w].items():
                            if solver.Value(assignment_var) == 1:
                                if comp_day > period[1]:
                                    day = index_to_date.get(comp_day, comp_day)
                                    feriados_domingos_compensacao[w]["domingos"]["no_compensation"].append(index_to_date[d])
                                    if day not in compensation_days_off[w]:
                                        compensation_days_off[w].append(day)
                                else:
                                    if d < period[0]:
                                        feriados_domingos_compensacao[w]["domingos"]["worked_before_period"].append((index_to_date[d], index_to_date[comp_day]))
                                    feriados_domingos_compensacao[w]["domingos"]["ld_given"].append((index_to_date[d], index_to_date[comp_day]))
                if contingente_vazios:
                    if w in contingente_vazios and len(contingente_vazios[w]) > 0:
                        for (d, comp_day), assignment_var in contingente_vazios[w].items():
                            if solver.Value(assignment_var) == 1:
                                if comp_day > period[1]:
                                    day = index_to_date.get(comp_day, comp_day)
                                    feriados_domingos_compensacao[w]["vazios"]["no_compensation"].append(index_to_date[d])
                                    if day not in compensation_days_off[w]:
                                        compensation_days_off[w].append(day)
                                else:
                                    if d < period[0]:
                                        feriados_domingos_compensacao[w]["vazios"]["worked_before_period"].append((index_to_date[d], index_to_date[comp_day]))
                                    feriados_domingos_compensacao[w]["vazios"]["ld_given"].append((index_to_date[d], index_to_date[comp_day]))
                if contingente_off_days:
                    if w in contingente_off_days and len(contingente_off_days[w]) > 0:
                        for (d, comp_day), assignment_var in contingente_off_days[w].items():
                            if solver.Value(assignment_var) == 1:
                                if comp_day > period[1]:
                                    day = index_to_date.get(comp_day, comp_day)
                                    feriados_domingos_compensacao[w]["folgas"]["no_compensation"].append(index_to_date[d])
                                    if day not in compensation_days_off[w]:
                                        compensation_days_off[w].append(day)
                                else:
                                    if d < period[0]:
                                        feriados_domingos_compensacao[w]["folgas"]["worked_before_period"].append((index_to_date[d], index_to_date[comp_day]))
                                    feriados_domingos_compensacao[w]["folgas"]["ld_given"].append((index_to_date[d], index_to_date[comp_day]))

                logger.info(f"\n\t\tholidays worked      : {len(special_days_worked[w])}, {special_days_worked[w]}"
                            f"\n\t\tsundays worked       : {len(sun[w])}, {sun[w]}"
                            f"\n\t\tempty days           : {len(special_empty_days[w])}, {special_empty_days[w]}"
                            f"\n\t\toff days             : {len(special_off_days[w])}, {special_off_days[w]}"
                            f"\n\t\tcompensation days off: {len(compensation_days_off[w])}, {compensation_days_off[w]}\n")
                logger.info(f"feriados e compensacoes: \n{w}: {feriados_domingos_compensacao[w]['feriados']}")
                logger.info(f"domingos e compensacoes: \n{w}: {feriados_domingos_compensacao[w]['domingos']}")
                logger.info(f"vazios e compensacoes: \n{w}: {feriados_domingos_compensacao[w]['vazios']}")
                logger.info(f"folgas e compensacoes: \n{w}: {feriados_domingos_compensacao[w]['folgas']}")
                
                # Store statistics for this worker
                worker_stats[w] = {
                    'L_count': l_count,
                    'LQ_count': lq_count,
                    'LD_count': ld_count,
                    'special_days_worked': special_days_count,
                    'sundays_worked': len(sun[w]),
                    'unassigned_days': unassigned_days,
                }
                
                table_data.append(worker_row)
                processed_workers += 1
                                    
                #logger.debug(f"Worker {w} processed: L={l_count}, LQ={lq_count}, LD={ld_count}, "
                #    f"TC={tc_count}, Special={special_days_count}, Unassigned={unassigned_days}")
                                    
            except Exception as e:
                logger.error(f"Error processing worker {w}: {e}")
                continue                  
        logger.info(f"Successfully processed {processed_workers} workers")
        
        # =================================================================
        # 6. CREATE DATAFRAME AND SAVE TO EXCEL
        # =================================================================
        logger.info("Creating DataFrame and saving to Excel")
        
        # Create DataFrame
        columns = ['Worker'] + [f'Day_{d}' for d in sorted(days_of_year)]
        df = pd.DataFrame(table_data, columns=columns)
        
        logger.info(f"DataFrame created with shape: {df.shape}")
        logger.info(f"DataFrame columns: {len(df.columns)} columns")
        
        # Save to Excel
        try:
            if posto_id:
                final_filename = output_filename + "_" + str(posto_id) + ".xlsx"
            else:
                final_filename = output_filename + ".xlsx"
            os.makedirs(os.path.dirname(final_filename), exist_ok=True)
            days_of_year_sorted = sorted(days_of_year)

            time_worked_shift_row_after = {f"Time_Worked_{s}": [f"Time_Worked_{s}"] + [time_worked_day_shift_after[f"time_worked_day_{s}"][i] for i in range(len(days_of_year_sorted))] for s in real_working_shift}

            # Append rows to DataFrame
            if workers_past:
                df_past = pd.DataFrame(table_data_past, columns=columns)
                df2 = pd.concat([df, df_past], ignore_index=True)
                for value in real_working_shift:
                    df2.loc[len(df2)] = [f"Original_{value}"] + [time_worked_day_shift[f"time_worked_day_{day_assignment}"][i] for i in range(len(days_of_year_sorted))]
            else:
                df2 = df.copy()
            for value in real_working_shift:
                df2.loc[len(df2)] = time_worked_shift_row_after[f"Time_Worked_{value}"]

            if eci_sibling_results_flag:
                for value in real_working_shift:
                    df2.loc[len(df2)] = [f"Sister_Section_{value}"] + [h_plus.get((i, value), -1) for i in range(len(days_of_year_sorted))]

            df2.to_excel(final_filename, index=False)
            logger.info(f"Schedule saved to: {final_filename}")
        except Exception as e:
            logger.warning(f"Could not save to Excel: {str(e)}")
        
        # =================================================================
        # 7. LOG FINAL STATISTICS
        # =================================================================
        logger.info("Final worker statistics:")
        for worker_id, stats in worker_stats.items():
            logger.info(f"  Worker {worker_id}: {stats}")
        
        logger.info("[OK] Solver completed successfully")
        df.columns = unique_dates_row
        return df , feriados_domingos_compensacao
        
    except Exception as e:
        logger.error(f"Error in solver: {str(e)}", exc_info=True)
        raise