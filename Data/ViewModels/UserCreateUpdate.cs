using System.ComponentModel.DataAnnotations;

namespace Data.ViewModels
{
    public class UserCreateUpdate
    {
        [Required(ErrorMessage = "User name is required.")]
        [StringLength(20, ErrorMessage = "User name cannot exceed 20 characters")]
        public string Name { get; set; }

        [Required(ErrorMessage = "Email address is required.")]
        [EmailAddress(ErrorMessage = "Invalid Email Address.")]
        public string Email { get; set; }
    }
}
